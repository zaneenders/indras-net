import Foundation
import IndraNode
import IndraRaft

/// The dashboard reads replica status and log pages locally. A linearizable job read is only
/// needed when a committed job command changes the displayed state.
actor DemoFeed {
  let cluster: DemoCluster
  let orders: DemoOrders
  let socket: String
  private var through: UInt64 = 0
  private var log: [String] = []
  private var owners: [UUID: [UInt64: String]] = [:]
  private var jobRows: [String] = []
  private var refreshJobs = true

  init(cluster: DemoCluster, orders: DemoOrders, socket: String) {
    self.cluster = cluster
    self.orders = orders
    self.socket = socket
  }

  func read(in context: ServiceContext) async throws -> DemoDashboardSnapshot {
    let reports = try await NodeControl.query(
      RaftStatus.serviceName, returning: RaftStatus.self, socket: socket, timeout: .seconds(3))
    let names = await cluster.topologyNames()
    let jobs = await orders.jobNames()
    let activity = await orders.workerActivity()
    let registrations = await context.receptionist.services()
    let registered = Set(registrations.filter { $0.registration.key.hasPrefix("indra.jobs.worker.") }.map(\.node.name))
    let workerNodes = await cluster.onlineWorkers().sorted { $0.name < $1.name }
    let slots = workerNodes.reduce(0) { $0 + $1.slots }
    let statuses = reports.compactMap { report -> RaftStatus? in
      guard case .responded(let status) = report.outcome, status.node == report.node.id.uuidString,
        status.group == context.storeID.uuidString,
        case .client(let origin) = context.replicaHosting, status.bootstrapNode == origin.uuidString
      else { return nil }
      return status
    }
    let term = statuses.map(\.term).max()
    let leader = statuses.first { $0.role == "leader" && $0.term == term }
    let reference = leader ?? statuses.max { $0.appliedIndex < $1.appliedIndex }
    var replicas: [String] = []
    var replicaRoles: [String: String] = [:]
    var summary = "Waiting for a leader"
    if let reference, let config = reference.configuration {
      let voters = Set(config.voters + (config.previousVoters ?? []))
      let members = voters.union(config.readers).sorted { name($0, in: names) < name($1, in: names) }
      replicas = members.map { id in
        let report = statuses.first { $0.node == id }
        let role = voters.contains(id) ? (report?.role ?? "offline voter") : "learner"
        let nodeName = name(id, in: names)
        replicaRoles[nodeName] = voters.contains(id) ? "voter" : "learner"
        return "\(nodeName)  ·  \(role)" + (report.map { "  ·  applied \($0.appliedIndex)" } ?? "")
      }
      if let leader {
        summary =
          "Leader \(name(leader.node, in: names)) · term \(leader.term) · commit \(leader.commitIndex)"
          + " · voters \(voters.count) · workers \(workerNodes.count) · slots \(slots)"
      }
      if reference.appliedIndex > through {
        try await readLog(from: reference, names: names, jobs: jobs)
      }
      if refreshJobs, leader != nil {
        jobRows = try await orders.jobRows(in: context)
        refreshJobs = false
      }
    }
    let workers = workerNodes.map { worker in
      let active = activity[worker.name] ?? []
      let role = worker.isReplica ? (replicaRoles[worker.name] ?? "replica") : "dedicated"
      let label = "\(worker.name)  \(role)  "
      if active.isEmpty, !registered.contains(worker.name) { return label + "registering" }
      let usage = "\(active.count)/\(worker.slots) busy"
      let orders = active.map { jobs[$0] ?? String($0.uuidString.prefix(8)) }
      guard let first = orders.min() else { return label + usage }
      let more = active.count > 1 ? " +\(active.count - 1)" : ""
      return label + usage + "  " + first + more
    }
    return DemoDashboardSnapshot(summary: summary, replicas: replicas, workers: workers, jobs: jobRows, log: log)
  }

  private func name(_ id: String, in names: [UUID: String]) -> String {
    UUID(uuidString: id).flatMap { names[$0] } ?? String(id.prefix(8))
  }

  private func readLog(from status: RaftStatus, names: [UUID: String], jobs: [UUID: String]) async throws {
    // Read only the applied prefix. Page back so that bursts of work cannot displace an unseen claim.
    let end = status.appliedIndex
    var cursor = end + 1
    var entries: [RaftLogRecord] = []
    var floor = through
    repeat {
      let query = RaftInspection(peer: status.node, group: status.store, query: .log(before: cursor))
      guard case .log(let page) = try await RaftClient.inspect(query, socket: socket) else {
        throw IndraError("Expected a Raft log page")
      }
      floor = max(floor, page.compactedThrough)
      entries += page.entries.filter { $0.index > floor && $0.index <= min(end, page.appliedIndex) }
      guard let before = page.olderBefore, before > floor + 1, before < cursor else { break }
      cursor = before
    } while true
    if floor > through {
      log.insert("Through #\(floor)  ·  compacted into snapshot", at: 0)
      refreshJobs = true
    }
    for entry in entries.reversed() {
      guard let text = describe(entry, names: names, jobs: jobs) else { continue }
      log.insert("#\(entry.index)  \(text)", at: 0)
    }
    log = Array(log.prefix(80))
    through = end
  }

  private func describe(_ entry: RaftLogRecord, names: [UUID: String], jobs: [UUID: String]) -> String? {
    switch entry.operation {
    case .recordBlob(let sha256, let nodeID, _):
      return "Blob \(sha256.prefix(12)) on \(name(nodeID.uuidString, in: names))"
    case .noOp: return nil
    case .membership(let membership):
      let voters = membership.voters.map { name($0, in: names) }.sorted().joined(separator: ", ")
      let learners = membership.readers.map { name($0, in: names) }.sorted().joined(separator: ", ")
      if let previous = membership.previousVoters {
        let old = previous.map { name($0, in: names) }.sorted().joined(separator: ", ")
        return "Joint voters  \(old) → \(voters)"
      }
      return "Voters  \(voters)" + (learners.isEmpty ? "" : "  ·  learner \(learners)")
    case .put(let key, _): return "Put  \(key)"
    case .delete(let key): return "Delete  \(key)"
    case .batch(let writes, let count, let ids):
      refreshJobs = refreshJobs || count > 0
      let label = (ids ?? []).compactMap { jobs[$0] }.joined(separator: ", ")
      let action = count == 1 && entry.result == "accepted" ? "job queued" : "\(count) jobs"
      let state = writes == 1 ? "1 state write" : "\(writes) state writes"
      return "\(label.isEmpty ? "Batch" : label)  ·  \(state) + \(action)" + disposition(entry.result)
    case .job(let description, let id, let action):
      refreshJobs = true
      guard let id, let action else { return description }
      let order = jobs[id] ?? String(id.uuidString.prefix(8))
      let summary: String
      switch action {
      case .enqueue: summary = "enqueue"
      case .claim(let worker, let attempt):
        let workerName = names[worker] ?? String(worker.uuidString.prefix(8))
        if entry.result == "claimed" { owners[id, default: [:]][attempt] = workerName }
        summary = "\(workerName)  ·  " + (entry.result == "claimed" ? "claimed job" : "claim request")
      case .renew(let token):
        summary =
          "\(owners[id]?[token] ?? "Attempt \(token)")  ·  "
          + (entry.result == "accepted" ? "lease renewed" : "lease renewal")
      case .finish(let token, let outcome):
        summary =
          "\(owners[id]?[token] ?? "Attempt \(token)")  ·  "
          + (entry.result == "accepted" ? outcome : "finish request")
      case .expire(let token):
        summary = "Attempt \(token)  ·  " + (entry.result == "accepted" ? "lease expired" : "expiry request")
      }
      return "\(order)  ·  \(summary)" + disposition(entry.result)
    }
  }

  private func disposition(_ result: String?) -> String {
    guard let result, result != "accepted", result != "claimed" else { return "" }
    return "  ·  \(result)"
  }
}
