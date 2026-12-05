import Foundation
import IndraNode
import IndraRaft
import _NIOFileSystem

actor DemoCluster {
  static let initialVoterNames = ["alpha", "beta", "gamma"]

  private enum Phase {
    case idle, starting, ready, changing, stopped
  }

  private struct Leadership {
    let leader: NodeIdentity
    let voters: Set<UUID>
    let readers: Set<UUID>
    let reporting: Set<UUID>
  }

  private enum Edit: Equatable {
    case add(slots: Int)
    case remove
  }

  private struct PendingChange {
    let edit: Edit
    let node: NodeIdentity
    let id: UUID
    let target: Set<UUID>
  }

  private let storeID = UUID()
  private let bootstrapID = UUID()
  private var phase = Phase.idle
  private var tasks: [UUID: Task<Void, any Error>] = [:]
  private var replicas: [NodeIdentity] = []
  private var workers: [(id: UUID, worker: DemoWorker)] = []
  private var names: [UUID: String] = [:]
  private var root: FilePath?
  private var clientSocket: String?
  private var nextReplica = 0
  private var nextWorker = 0
  private var workerServices: (@Sendable (String, Int) -> [ServiceInstaller])?
  private var pending: PendingChange?

  func topologyNames() -> [UUID: String] { names }

  func onlineWorkers() -> [DemoWorker] { workers.map(\.worker) }

  func describeWorkers() -> String {
    guard !workers.isEmpty else { return "No workers serving the orders queue." }
    let names = onlineWorkers().sorted { $0.name < $1.name }.map { worker in
      "\(worker.name) (\(worker.isReplica ? "replica" : "dedicated"), slots=\(worker.slots))"
    }
    return "Worker nodes serving the orders queue: " + names.joined(separator: ", ")
  }

  func start(
    in root: FilePath, clientServices: [ServiceInstaller],
    workerServices: @escaping @Sendable (String, Int) -> [ServiceInstaller], voterSlots: [String: Int]
  ) async throws {
    guard phase == .idle else { throw IndraError("The demo cluster has already started") }
    for (name, slots) in voterSlots {
      guard Self.initialVoterNames.contains(name) else { throw IndraError("Unknown initial voter \(name)") }
      try DemoWorker.validate(slots: slots)
    }
    phase = .starting
    self.root = root
    self.workerServices = workerServices
    do {
      let bootstrapSocket = root.appending("alpha/control.sock").string
      for name in Self.initialVoterNames {
        let node = try await launchReplica(name: name, slots: voterSlots[name] ?? 0, root: root)
        if node.id != bootstrapID {
          try await waitForReplica(node.id, socket: bootstrapSocket)
          _ = try await RaftClient.changeMembership(.add(node.id), group: nil, requestID: UUID(), socket: bootstrapSocket)
        }
      }
      for _ in 0..<2 { _ = try await launchWorker(in: root) }
      _ = try await launch(
        name: "client", id: UUID(), directory: root.appending("client"), hosting: .client(bootstrapNode: bootstrapID),
        services: clientServices, worker: nil)
      let socket = root.appending("client/control.sock").string
      clientSocket = socket
      _ = try await waitForLeader(socket: socket, expected: Set(replicas.map(\.id)))
      try checkActive()
      phase = .ready
    } catch {
      await stop()
      throw error
    }
  }

  func addWorker() async throws -> String {
    guard phase == .ready, let root else {
      throw IndraError("A cluster change is already in progress")
    }
    guard workers.count(where: { !$0.worker.isReplica }) < 4 else {
      throw IndraError("This demo supports four dedicated workers. Remove a worker first.")
    }
    phase = .changing
    defer { if phase == .changing { phase = .ready } }
    let node = try await launchWorker(in: root)
    return "Started \(node.name) on the packing queue."
  }

  func removeWorker() async throws -> String {
    guard phase == .ready else { throw IndraError("A cluster change is already in progress") }
    guard let node = workers.last(where: { !$0.worker.isReplica }) else {
      throw IndraError("There are no dedicated workers running.")
    }
    phase = .changing
    defer { if phase == .changing { phase = .ready } }
    await stopNode(node.id)
    return "Stopped \(node.worker.name)."
  }

  private func launchWorker(in root: FilePath) async throws -> NodeIdentity {
    nextWorker += 1
    let name = "worker-\(nextWorker)"
    return try await launch(
      name: name, id: UUID(), directory: root.appending(name), hosting: .client(bootstrapNode: bootstrapID),
      services: [], worker: DemoWorker(name: name, slots: 1, isReplica: false))
  }

  func addVoter(slots: Int) async throws -> String {
    try DemoWorker.validate(slots: slots)
    return try await changeVoters(.add(slots: slots))
  }

  func removeVoter() async throws -> String {
    try await changeVoters(.remove)
  }

  private func changeVoters(_ edit: Edit) async throws -> String {
    guard phase == .ready, let root, let socket = clientSocket else {
      throw IndraError("A cluster change is already in progress")
    }
    phase = .changing
    defer { if phase == .changing { phase = .ready } }

    let change: PendingChange
    if let pending {
      guard pending.edit == edit else {
        switch pending.edit {
        case .add(let slots):
          throw IndraError("Retry adding \(pending.node.name) with \(slots) job slots")
        case .remove:
          throw IndraError("Retry removing \(pending.node.name)")
        }
      }
      change = pending
    } else {
      let current = try await waitForLeader(socket: socket, expected: nil)
      switch edit {
      case .add(let slots):
        guard current.voters.count < 5 else {
          throw IndraError("This demo supports five voters. Remove a voter first.")
        }
        let node: NodeIdentity
        if let learner = replicas.first(where: { replica in
          current.readers.contains(replica.id) && tasks[replica.id] != nil
            && (workers.first { $0.id == replica.id }?.worker.slots ?? 0) == slots
        }) {
          node = learner
        } else {
          nextReplica += 1
          let name = nextReplica == 1 ? "delta" : nextReplica == 2 ? "epsilon" : "replica-\(nextReplica + 3)"
          node = try await launchReplica(name: name, slots: slots, root: root)
        }
        change = PendingChange(edit: edit, node: node, id: UUID(), target: current.voters.union([node.id]))
      case .remove:
        let candidates = replicas.reversed().filter { current.voters.contains($0.id) && $0.id != current.leader.id }
        guard let node = candidates.first(where: { !current.reporting.contains($0.id) }) ?? candidates.first else {
          throw IndraError("The store needs at least one voter. Add a voter first.")
        }
        change = PendingChange(edit: edit, node: node, id: UUID(), target: current.voters.subtracting([node.id]))
      }
      pending = change
    }

    let mutation: IndraRaft.MembershipChange
    switch edit {
    case .add:
      // A retry can already have a receipt even if the learner is offline.
      mutation = .add(change.node.id)
    case .remove:
      mutation = .drop([change.node.id])
    }
    // Preserve the request ID if a caller loses the reply after commit.
    try checkActive()
    let index: UInt64
    do {
      index = try await RaftClient.changeMembership(mutation, group: nil, requestID: change.id, socket: socket)
    } catch StoreMembershipError.timedOut {
      pending = nil
      throw StoreMembershipError.timedOut
    }
    _ = try await waitForLeader(socket: socket, expected: change.target)
    if edit == .remove { await stopNode(change.node.id) }
    pending = nil
    let verb = edit == .remove ? "Removed" : "Added"
    let membership = change.target.count == 1 ? "1 voter" : "\(change.target.count) voters"
    return "\(verb) \(change.node.name) at log index \(index). The store now has \(membership)."
  }

  func stopLeader() async throws -> String {
    guard phase == .ready, pending == nil, let socket = clientSocket else {
      throw IndraError("Finish the current membership change first")
    }
    phase = .changing
    defer { if phase == .changing { phase = .ready } }
    let current = try await waitForLeader(socket: socket, expected: nil)
    guard current.reporting.count - 1 >= current.voters.count / 2 + 1 else {
      throw IndraError("Stopping this leader would lose quorum. Add a voter or remove an offline voter first.")
    }
    try checkActive()
    await stopNode(current.leader.id)
    let next = try await waitForLeader(socket: socket, expected: current.voters)
    return
      "Stopped \(current.leader.name). \(next.leader.name) is the new leader with \(next.reporting.count) voters online."
  }

  private func stopNode(_ id: UUID) async {
    guard let task = tasks[id] else { return }
    workers.removeAll { $0.id == id }
    task.cancel()
    _ = await task.result
    tasks.removeValue(forKey: id)
  }

  func stop() async {
    phase = .stopped
    workers.removeAll()
    let running = tasks
    for task in running.values { task.cancel() }
    for task in running.values { _ = await task.result }
    tasks.removeAll()
  }

  private func launchReplica(name: String, slots: Int, root: FilePath) async throws -> NodeIdentity {
    let directory = root.appending(name)
    let first = replicas.isEmpty
    let node = try await launch(
      name: name, id: first ? bootstrapID : UUID(), directory: directory,
      hosting: .replica(
        directory: directory.appending("store").string,
        startup: first ? .bootstrap : .join(bootstrapNode: bootstrapID)),
      services: [], worker: slots == 0 ? nil : DemoWorker(name: name, slots: slots, isReplica: true))
    replicas.append(node)
    return node
  }

  private func launch(
    name: String, id: UUID, directory: FilePath, hosting: ReplicaHosting,
    services: [ServiceInstaller], worker: DemoWorker?
  ) async throws -> NodeIdentity {
    try checkActive()
    guard let workerServices else { throw IndraError("The demo cluster has not started") }
    let installers = services + (worker.map { workerServices($0.name, $0.slots) } ?? [])
    let fileSystem = FileSystem.shared
    try await fileSystem.createDirectory(
      at: directory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
    if case .replica(let path, _) = hosting {
      try await fileSystem.createDirectory(
        at: FilePath(path), withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
    }
    let config = directory.appending("config.json").string
    let socket = directory.appending("control.sock").string
    let seeds = replicas.filter { tasks[$0.id] != nil }.map(\.address)
    let configuration = try await NodeConfiguration(
      id: id, name: name, cluster: "demo-\(storeID)", storeID: storeID,
      services: .init(replicaHosting: hosting, blobDirectory: nil, setuDirectory: nil), controlSocket: socket,
      listenHost: "127.0.0.1", advertisedHost: "127.0.0.1", port: 0, seeds: seeds,
      probeIntervalMilliseconds: 300, requestTimeoutMilliseconds: 1_000
    ).create(path: config)
    try checkActive()
    let (events, ready) = AsyncThrowingStream<NodeIdentity, any Error>.makeStream(bufferingPolicy: .bufferingNewest(1))
    tasks[id] = Task {
      defer {
        workers.removeAll { $0.id == id }
        tasks.removeValue(forKey: id)
      }
      do {
        try await runNode(configuration: configuration, services: installers) {
          ready.yield($0)
          ready.finish()
        }
        ready.finish()
      } catch {
        ready.finish(throwing: error)
        throw error
      }
    }
    do {
      var iterator = events.makeAsyncIterator()
      let node = try await iterator.next()
      try checkActive()
      guard let node, tasks[node.id] != nil else { throw IndraError("\(name) stopped before it was ready") }
      names[node.id] = node.name
      if let worker { workers.append((node.id, worker)) }
      return node
    } catch {
      await stopNode(id)
      throw error
    }
  }

  private func waitForReplica(_ id: UUID, socket: String) async throws {
    let deadline = ContinuousClock.now + .seconds(15)
    repeat {
      try checkActive()
      if case .services(let services) = try await NodeControl.request(.services, socket: socket, timeout: .seconds(2)),
        services.contains(where: { $0.node.id == id && $0.registration.key == RaftStatus.serviceName })
      {
        return
      }
      try await Task.sleep(for: .milliseconds(100))
    } while .now < deadline
    throw IndraError("Discovery did not find the Raft replica \(id)")
  }

  private func waitForLeader(socket: String, expected: Set<UUID>?) async throws -> Leadership {
    let deadline = ContinuousClock.now + .seconds(20)
    repeat {
      try checkActive()
      let reports = try await NodeControl.query(
        RaftStatus.serviceName, returning: RaftStatus.self, socket: socket, timeout: .seconds(3))
      let statuses = reports.compactMap { report -> RaftStatus? in
        guard tasks[report.node.id] != nil, case .responded(let status) = report.outcome,
          status.node == report.node.id.uuidString, status.group == storeID.uuidString,
          status.bootstrapNode == bootstrapID.uuidString
        else { return nil }
        return status
      }
      for leader in statuses where leader.role == "leader" {
        guard let config = leader.configuration, config.previousVoters == nil,
          let node = replicas.first(where: { $0.id.uuidString == leader.node })
        else { continue }
        let voters = Set(config.voters.compactMap(UUID.init(uuidString:)))
        let reporting = Set(
          statuses.compactMap { status -> UUID? in
            guard status.term == leader.term, status.leader == leader.node, status.configuration == config,
              let id = UUID(uuidString: status.node), voters.contains(id)
            else { return nil }
            return id
          })
        guard voters.contains(node.id), reporting.count > voters.count / 2 else { continue }
        if let expected, expected != voters || !expected.intersection(tasks.keys).isSubset(of: reporting) { continue }
        return Leadership(
          leader: node, voters: voters, readers: Set(config.readers.compactMap(UUID.init(uuidString:))),
          reporting: reporting)
      }
      try await Task.sleep(for: .milliseconds(100))
    } while .now < deadline
    throw IndraError("Timed out waiting for the voters to agree on a leader and committed membership")
  }

  private func checkActive() throws {
    try Task.checkCancellation()
    if phase == .stopped { throw CancellationError() }
  }
}
