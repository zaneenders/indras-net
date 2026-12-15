import Foundation
import IndraRaft
import IndraRuntime
import Observation
import Slate
import TCPActorSystem

@MainActor public func runMonitor(socket: String) async throws {
  var screen = MonitorScreen(socket: socket)
  let session = ScreenSession(maximumOutputBytes: 4 * 1_048_576, taskCapacity: 6)
  do {
    try await session.run(
      application: &screen, inputFileDescriptor: 0, outputFileDescriptor: 1, signalHandling: .managed)
  } catch ScreenApplicationError.cancelled { return }
}

enum MonitorReading: Sendable {
  case snapshot(
    MonitorSnapshot, services: [DiscoveredService]?, raft: [ServiceReport<RaftStatus>]?,
    configuredStore: RaftStoreIdentity?, receivedAt: ContinuousClock.Instant)
  case failure(String)
}

private func poll(socket: String, readings: ScreenSource<MonitorReading>) async {
  while !Task.isCancelled {
    let reading: MonitorReading
    do {
      async let services = discoveredServices(socket: socket)
      async let configuredStore = try? RaftClient.configuredStore(socket: socket)
      async let raft = raftReports(socket: socket)
      guard case .monitor(let snapshot) = try await NodeControl.request(.monitor, socket: socket, timeout: .seconds(3))
      else { throw IndraError("Expected a monitor snapshot. Check that the daemon supports monitor.") }
      let receivedAt = ContinuousClock.now
      reading = .snapshot(
        snapshot, services: await services, raft: await raft, configuredStore: await configuredStore,
        receivedAt: receivedAt)
    } catch {
      guard !Task.isCancelled else { return }
      reading = .failure(String(describing: error))
    }
    readings.publish(reading)
    do { try await Task.sleep(for: .seconds(1)) } catch { return }
  }
}

private func discoveredServices(socket: String) async -> [DiscoveredService]? {
  guard case .services(let services) = try? await NodeControl.request(.services, socket: socket, timeout: .seconds(3))
  else { return nil }
  return services
}

private func raftReports(socket: String) async -> [ServiceReport<RaftStatus>]? {
  try? await NodeControl.query(RaftStatus.serviceName, returning: RaftStatus.self, socket: socket, timeout: .seconds(1))
}

enum MonitorTab: String, CaseIterable, Sendable {
  case swim = "SWIM"
  case raft = "Raft"
  case transfers = "Setu"
  case services = "Services"
}

struct MonitorModel: Sendable {
  var status: NodeStatus? { snapshot?.status }
  var snapshot: MonitorSnapshot?
  var error: String?
  var receivedAt: ContinuousClock.Instant?
  var selectedProcess: UUID?
  var inboundRate: Double?
  var outboundRate: Double?
  var history: [Double] = []
  var showDetails = false
  private(set) var selectedServiceIndex = 0
  private var serviceHostID: UUID?
  private(set) var tab: MonitorTab = .swim
  var isRaftClient: Bool {
    guard let node = status?.node.id, let services else { return false }
    return !services.contains { $0.node.id == node && $0.registration.key == RaftStatus.serviceName }
  }
  private var raftGroupID: RaftStoreIdentity?
  private var configuredStore: RaftStoreIdentity?
  var canWriteRaftGroup: Bool {
    guard let configuredStore else { return false }
    return raftGroup?.id == configuredStore
  }
  private var raftReplicaID: String?
  private var lastSwimSelection: UUID?
  private(set) var raftGroups: [MonitorRaftGroup]?
  private(set) var rollout: RolloutHealth?
  private(set) var buildIndex = 0
  var runningBuilds: [RolloutHealth.BuildCount] { rollout?.builds.filter { $0.runningNodes > 0 } ?? [] }

  mutating func nextBuild() {
    let count = runningBuilds.count
    guard count > 0 else { return }
    buildIndex = (buildIndex + 1) % count
  }
  private var services: [DiscoveredService]?
  private var raft: [ServiceReport<RaftStatus>]?
  var manualPing: ManualPing?

  mutating func apply(_ reading: MonitorReading) {
    switch reading {
    case .failure(let message): error = message
    case .snapshot(let next, let services, let raft, let configuredStore, let receivedAt):
      self.configuredStore = configuredStore
      let previousProcess = serviceNode?.endpoint.systemID
      self.services = services
      self.raft = raft
      raftGroups = raft.map { MonitorRaftGroup.collect(reports: $0, status: next.status) }
      let health = RolloutHealth.collect(status: next.status, groups: raftGroups)
      rollout = health
      buildIndex = min(buildIndex, max(0, runningBuilds.count - 1))
      apply(next, receivedAt: receivedAt)
      selectedServiceIndex =
        previousProcess == serviceNode?.endpoint.systemID ? min(selectedServiceIndex, lastServiceIndex) : 0
    }
  }

  private mutating func apply(_ nextSnapshot: MonitorSnapshot, receivedAt: ContinuousClock.Instant) {
    error = nil
    let next = nextSnapshot.status
    let sameProcess = status?.node.endpoint.systemID == next.node.endpoint.systemID
    inboundRate = nil
    outboundRate = nil
    if sameProcess, let before = snapshot {
      let elapsed = nextSnapshot.uptimeSeconds - before.uptimeSeconds
      if elapsed > 0, nextSnapshot.inbound.messages >= before.inbound.messages,
        nextSnapshot.outbound.messages >= before.outbound.messages
      {
        inboundRate = Double(nextSnapshot.inbound.messages - before.inbound.messages) / elapsed
        outboundRate = Double(nextSnapshot.outbound.messages - before.outbound.messages) / elapsed
      }
    }
    if !sameProcess { history.removeAll(keepingCapacity: true) }
    if let inboundRate, let outboundRate {
      if history.count == 60 { history.removeFirst() }
      history.append(inboundRate + outboundRate)
    }
    snapshot = nextSnapshot
    self.receivedAt = receivedAt
    if !next.members.contains(where: { $0.node.endpoint.systemID == selectedProcess }) {
      selectedProcess = next.members.first?.node.endpoint.systemID
    }
  }

  var selectedIndex: Int? { status?.members.firstIndex { $0.node.endpoint.systemID == selectedProcess } }
  var selected: Member? {
    guard let selectedIndex else { return nil }
    return status?.members[selectedIndex]
  }

  var serviceHosts: [Member] {
    guard let status else { return [] }
    return [Member(node: status.node, state: .alive)] + status.members
  }

  var serviceHostIndex: Int { serviceHosts.firstIndex { $0.node.id == serviceHostID } ?? 0 }

  var serviceNode: NodeIdentity? {
    if tab == .services { return serviceHosts.first { $0.node.id == serviceHostID }?.node ?? status?.node }
    return selected?.node ?? status?.node
  }

  var selectedNodeServices: [ServiceRegistration]? {
    guard let node = serviceNode else { return nil }
    return registrations(on: node)
  }

  func registrations(on node: NodeIdentity) -> [ServiceRegistration]? {
    services?.compactMap {
      $0.node.id == node.id && $0.node.endpoint == node.endpoint ? $0.registration : nil
    }
  }

  func serviceRole(_ node: NodeIdentity) -> String {
    let group = raftGroups?.first { $0.id == configuredStore } ?? raftGroups?.first
    if let replica = group?.replicas.first(where: { $0.id == node.id.uuidString }) {
      if group?.leaderID == replica.id { return "leader" }
      return replica.membership.rawValue.lowercased()
    }
    return group?.configuration == nil ? "unknown" : "client"
  }

  func serviceSummary(_ member: Member, columns: Int) -> String {
    guard member.state == .alive || member.state == .suspect else { return "offline" }
    guard let registrations = registrations(on: member.node) else { return "unavailable" }
    var names: Set<String> = []
    var queues: Set<String> = []
    for registration in registrations {
      let key = registration.key
      if key.hasPrefix("indra.blobs.") {
        names.insert("blobs")
      } else if StoreService.isWorkerService(key) {
        let queue = key.split(separator: ".").dropFirst(3).first
        queues.insert(queue.map(String.init) ?? "worker")
      } else if ![RaftStatus.serviceName, "indra.membership.swim.v1", "indra.receptionist.v1", "indra.health.v1"]
        .contains(key)
      {
        names.insert(key)
      }
    }
    let full = names.union(queues).sorted().joined(separator: ", ")
    if full.isEmpty { return "—" }
    if full.count <= columns { return full }
    let compact = queues.map { queue in
      var parts = queue.split(separator: "-")
      if let suffix = parts.last, suffix.hasPrefix("v"), Int(suffix.dropFirst()) != nil { parts.removeLast() }
      return parts.last.map(String.init) ?? queue
    }
    let labels = names.union(compact)
    let summary = labels.sorted().joined(separator: ", ")
    if labels.count == names.count + queues.count, summary.count <= columns { return summary }
    return "\(names.count + queues.count) services"
  }

  func isWorker(_ node: NodeIdentity) -> Bool {
    services?.contains {
      $0.node.id == node.id && $0.node.endpoint == node.endpoint && StoreService.isWorkerService($0.registration.key)
    } == true
  }

  var selectedRaftReport: ServiceReport<RaftStatus>.Outcome? {
    guard let node = serviceNode else { return nil }
    return raftReport(for: node)
  }

  private func raftReport(for node: NodeIdentity) -> ServiceReport<RaftStatus>.Outcome? {
    raft?.first { $0.node.id == node.id && $0.node.endpoint == node.endpoint }?.outcome
  }

  func nonmemberGroup(for node: NodeIdentity) -> MonitorRaftGroup? {
    guard case .responded(let report) = raftReport(for: node),
      let group = raftGroups?.first(where: { $0.id == report.store }), group.isNonmember(node.id.uuidString)
    else { return nil }
    return group
  }

  private var lastServiceIndex: Int { max(0, (selectedNodeServices?.count ?? 0) - 1) }

  mutating func moveService(_ offset: Int) {
    selectedServiceIndex = max(0, min(lastServiceIndex, selectedServiceIndex + offset))
  }

  var raftGroup: MonitorRaftGroup? {
    raftGroups?.first { $0.id == raftGroupID } ?? raftGroups?.first
  }

  var selectedRaftReplicaIndex: Int {
    raftGroup?.replicas.firstIndex { $0.id == raftReplicaID } ?? 0
  }

  var selectedRaftReplica: MonitorRaftGroup.Replica? {
    guard let replicas = raftGroup?.replicas, !replicas.isEmpty else { return nil }
    return replicas[selectedRaftReplicaIndex]
  }

  func raftPeerName(_ id: String) -> String {
    if status?.node.id.uuidString == id, let local = status?.node.name { return local }
    return status?.members.first { $0.node.id.uuidString == id }?.node.name ?? String(id.prefix(8))
  }

  var membershipEditor: MonitorRaftMembership? {
    guard tab == .swim || tab == .raft else { return nil }
    if tab == .swim {
      guard error == nil, let node = status?.node, isWorker(node), let group = nonmemberGroup(for: node),
        group.id == configuredStore, group.configuration?.previousVoters == nil
      else { return nil }
      return MonitorRaftMembership(
        group: group.id, node: node.id, name: node.name, canRemove: false, canConfigureWorker: true, votersAfter: nil)
    }
    guard error == nil, canWriteRaftGroup, let group = raftGroup, let configuration = group.configuration,
      configuration.previousVoters == nil,
      let replica = selectedRaftReplica, let id = UUID(uuidString: replica.id)
    else { return nil }
    let votersAfter = replica.membership == .voter ? configuration.voters.count - 1 : nil
    guard votersAfter != 0 else { return nil }
    let canRemove = replica.membership == .voter || replica.membership == .learner
    let canConfigureWorker = replica.status != nil && (status?.node).map { $0.id == id && isWorker($0) } == true
    guard canRemove || canConfigureWorker else { return nil }
    return MonitorRaftMembership(
      group: group.id, node: id, name: replica.name, canRemove: canRemove, canConfigureWorker: canConfigureWorker,
      votersAfter: votersAfter)
  }

  mutating func selectTab(_ next: MonitorTab) {
    guard tab != next else { return }
    tab = next
    selectedServiceIndex = 0
    guard next == .raft else { return }
    if lastSwimSelection != selectedProcess || (raftGroupID == nil && raftReplicaID == nil),
      case .responded(let status) = selectedRaftReport
    {
      raftGroupID = status.store
      raftReplicaID = status.node
    }
    lastSwimSelection = selectedProcess
  }

  mutating func moveRaftGroup(_ offset: Int) {
    guard let groups = raftGroups, let current = raftGroup,
      let index = groups.firstIndex(where: { $0.id == current.id })
    else { return }
    raftGroupID = groups[(index + offset % groups.count + groups.count) % groups.count].id
    raftReplicaID = nil
  }

  mutating func move(_ offset: Int) {
    if tab == .transfers { return }
    if tab == .services {
      let hosts = serviceHosts
      guard !hosts.isEmpty else { return }
      let next = hosts[max(0, min(hosts.count - 1, serviceHostIndex + offset))].node.id
      if next != serviceHostID { selectedServiceIndex = 0 }
      serviceHostID = next
      return
    }
    if tab == .raft {
      guard let replicas = raftGroup?.replicas, !replicas.isEmpty else { return }
      raftReplicaID = replicas[max(0, min(replicas.count - 1, selectedRaftReplicaIndex + offset))].id
      return
    }
    guard let members = status?.members, !members.isEmpty else { return }
    let next = members[max(0, min(members.count - 1, (selectedIndex ?? 0) + offset))].node.endpoint.systemID
    if selectedProcess != next { selectedServiceIndex = 0 }
    selectedProcess = next
  }
}

@MainActor @Observable final class MonitorScreen: ScreenApplication {
  private let socket: String?
  let tabHits = HitMap<MonitorTab>(capacity: MonitorTab.allCases.count)
  var pings: MonitorPings?
  var model = MonitorModel()
  private(set) var raftOverlay: MonitorRaftOverlay?
  private let raftRequests = ScreenSource<MonitorRaftAction>(policy: .ordered(capacity: 1))
  private let raftResults = ScreenSource<MonitorRaftAction.Result>(policy: .latest)

  init(socket: String?) { self.socket = socket }

  func start(in session: ScreenSession) {
    guard let socket else { return }
    let readings = ScreenSource<MonitorReading>(policy: .latest)
    let pings = MonitorPings()
    self.pings = pings
    precondition(session.consume(readings, at: 0) { [self] reading in model.apply(reading) })
    precondition(session.startTask(at: 1) { await poll(socket: socket, readings: readings) })
    precondition(session.startTask(at: 2) { await pings.run(socket: socket) })
    precondition(session.consume(pings.updates, at: 3) { [self] result in model.manualPing = result })
    let requests = raftRequests
    let results = raftResults
    precondition(
      session.startTask(at: 4) { await MonitorRaftAction.run(socket: socket, requests: requests, results: results) })
    precondition(session.consume(results, at: 5) { [self] result in receiveRaftAction(result) })
  }

  func stop() async {
    pings?.finish()
    raftRequests.finish()
    raftResults.finish()
  }

  static var configuration: ScreenApplicationConfiguration {
    ScreenApplicationConfiguration(
      maximumSize: TerminalSize(columns: 320, rows: 120), viewportOverflow: .clip,
      mouseTracking: true, enhancedKeyboard: true, kittyGraphicsQueryID: nil,
      capabilities: TerminalCapabilities(color: .trueColor, unicode: .grapheme),
      maximumPasteBytes: MonitorDictionaryEditor.capacity,
      layoutBudget: MonitorView.layoutBudget)
  }

  var tickInterval: Duration? { .seconds(1) }

  func event(_ event: borrowing ScreenEvent, copyBuffer: inout CopyBuffer) -> ScreenUpdate {
    switch event {
    case .key(let key, let modifiers)
    where key == .control(.c)
      || (key == .character("c") && modifiers.contains(.control)):
      return .quit
    default: break
    }
    if let raftOverlay {
      return raftEvent(event, overlay: raftOverlay, copyBuffer: &copyBuffer)
    }
    switch event {
    case .tick:
      return .redraw
    case .mouse(let mouse):
      guard mouse.action == .press, mouse.button == .left, let hit = tabHits.hitTest(mouse) else { return .none }
      model.selectTab(hit.id)
      return .redraw
    case .key(let key, let modifiers):
      if Self.isTabSwitch(key, modifiers: modifiers) {
        switchTab(key)
        return .redraw
      }
      if let offset = Self.shiftedNavigationOffset(key, modifiers: modifiers) {
        model.move(offset)
        return .redraw
      }
      switch key {
      case .character("q"): return .quit
      case .character("b") where model.tab == .swim && modifiers.withoutLocks.isEmpty: model.nextBuild()
      case .escape where model.tab != .swim: model.selectTab(.swim)
      case .escape:
        if model.showDetails { model.showDetails = false } else { return .quit }
      case .up, .character("k"): model.move(-1)
      case .down, .character("j"): model.move(1)
      case .left where model.tab == .raft: model.moveRaftGroup(-1)
      case .right where model.tab == .raft: model.moveRaftGroup(1)
      case .left: model.moveService(-1)
      case .right: model.moveService(1)
      case .character("l"), .character("s"), .character("S"), .character("d"), .character("D"):
        guard let kind = MonitorRaftInspection.Kind(key: key) else { return .none }
        if model.tab == .raft, let group = model.raftGroup, let replica = model.selectedRaftReplica {
          openRaftInspection(kind, group: group.id, peer: replica.id, name: replica.name)
        } else if model.tab == .swim, model.showDetails, let node = model.serviceNode,
          let group = model.nonmemberGroup(for: node)
        {
          openRaftInspection(kind, group: group.id, peer: node.id.uuidString, name: node.name)
        } else {
          return .none
        }
      case .character("w"), .character("W"):
        guard model.tab == .raft, model.canWriteRaftGroup, let group = model.raftGroup,
          let write = try? MonitorRaftWrite(group: group.id, name: group.name)
        else { return .none }
        raftOverlay = .write(write)
      case .character("m"), .character("M"):
        guard let membership = model.membershipEditor else { return .none }
        raftOverlay = .membership(membership)
      case .enter:
        guard model.tab == .swim else { return .none }
        model.showDetails.toggle()
      case .character("p"):
        guard modifiers.withoutLocks.isEmpty, model.tab == .swim, let node = model.selected?.node, let pings else {
          return .none
        }
        pings.ping(node)
        model.manualPing = pings.read()
      default: return .none
      }
      return .redraw
    default: return .none
    }
  }

  private static func shiftedNavigationOffset(_ key: InputKey, modifiers: KeyModifiers) -> Int? {
    let modifiers = modifiers.withoutLocks
    guard modifiers.isEmpty || modifiers == .shift else { return nil }
    switch key {
    case .character("N"): return 1
    case .character("P"): return -1
    case .character("n") where modifiers == .shift: return 1
    case .character("p") where modifiers == .shift: return -1
    default: return nil
    }
  }

  private static func isTabSwitch(_ key: InputKey, modifiers: KeyModifiers) -> Bool {
    let modifiers = modifiers.withoutLocks
    switch key {
    case .character("H"), .character("L"): return modifiers.isEmpty || modifiers == .shift
    case .character("h"), .character("l"): return modifiers == .shift
    default: return false
    }
  }

  private func switchTab(_ key: InputKey) {
    raftOverlay = nil
    let tabs = MonitorTab.allCases
    guard let index = tabs.firstIndex(of: model.tab) else { return }
    let offset = key == .character("H") || key == .character("h") ? -1 : 1
    model.selectTab(tabs[(index + offset + tabs.count) % tabs.count])
  }

  private func openRaftInspection(
    _ kind: MonitorRaftInspection.Kind, group: RaftStoreIdentity, peer: String, name: String
  ) {
    var inspection = MonitorRaftInspection(kind: kind, group: group, peer: peer, name: name)
    inspect(&inspection)
    raftOverlay = .inspection(inspection)
  }

  private func inspect(_ inspection: inout MonitorRaftInspection) {
    let action = MonitorRaftAction(id: UUID(), operation: .inspect(inspection.request))
    inspection.reply = nil
    inspection.failure = nil
    if raftRequests.publish(action) == .accepted {
      inspection.pending = action.id
    } else {
      inspection.failure = "Inspection is busy. Press R to retry."
    }
  }

  private func raftEvent(
    _ event: borrowing ScreenEvent, overlay: MonitorRaftOverlay, copyBuffer: inout CopyBuffer
  ) -> ScreenUpdate {
    switch event {
    case .tick: return .redraw
    default: break
    }
    switch overlay {
    case .inspection(var inspection):
      let key: InputKey
      switch event {
      case .key(let input, let modifiers):
        if Self.isTabSwitch(input, modifiers: modifiers) {
          switchTab(input)
          return .redraw
        }
        if let offset = Self.shiftedNavigationOffset(input, modifiers: modifiers) {
          key = offset < 0 ? .pageUp : .pageDown
        } else {
          key = input
        }
      default: return .none
      }
      switch key {
      case .escape:
        raftOverlay = nil
        return .redraw
      case .character("q"): return .quit
      case .character("l"), .character("s"), .character("S"), .character("d"), .character("D"):
        guard let kind = MonitorRaftInspection.Kind(key: key), inspection.kind != kind, inspection.pending == nil
        else { return .none }
        inspection = MonitorRaftInspection(
          kind: kind, group: inspection.group, peer: inspection.peer, name: inspection.name)
        inspect(&inspection)
      case .left: inspection.pan(-16, peerName: model.raftPeerName)
      case .right: inspection.pan(16, peerName: model.raftPeerName)
      default:
        guard inspection.move(key) else { return .none }
        inspect(&inspection)
      }
      raftOverlay = .inspection(inspection)
    case .write(let write):
      return raftWriteEvent(event, write: write, copyBuffer: &copyBuffer)
    case .membership(let membership):
      switch event {
      case .key(let key, let modifiers) where modifiers.withoutLocks.isEmpty || modifiers.withoutLocks == .shift:
        return raftMembershipEvent(key, edit: membership)
      default: return .none
      }
    }
    return .redraw
  }

  private func raftMembershipEvent(_ key: InputKey, edit: MonitorRaftMembership) -> ScreenUpdate {
    var edit = edit
    if case .pending = edit.phase { return .none }
    if key == .escape {
      raftOverlay = nil
      return .redraw
    }
    switch (edit.phase, key) {
    case (.choose, .character("d")), (.choose, .character("D")):
      guard edit.canRemove else { return .none }
      edit.phase = .confirm(.remove)
    case (.choose, .character("o")), (.choose, .character("O")):
      guard edit.canConfigureWorker else { return .none }
      edit.phase = .confirm(.workerOnly)
    case (.confirm(let change), .enter), (.failed(let change, _), .enter):
      let requestID = edit.requestID ?? UUID()
      edit.requestID = requestID
      let operation: MonitorRaftAction.Operation =
        switch change {
        case .remove: .remove(group: edit.group, node: edit.node, requestID: requestID)
        case .workerOnly:
          .configureWorkerOnly(RaftWorkerOnly(group: edit.group, node: edit.node, requestID: requestID))
        }
      let action = MonitorRaftAction(id: UUID(), operation: operation)
      edit.phase =
        raftRequests.publish(action) == .accepted ? .pending(change, action.id) : .failed(change, "Raft is busy.")
    default: return .none
    }
    raftOverlay = .membership(edit)
    return .redraw
  }

  private func raftWriteEvent(
    _ event: borrowing ScreenEvent, write: MonitorRaftWrite, copyBuffer: inout CopyBuffer
  ) -> ScreenUpdate {
    guard write.pending == nil else { return .none }
    let action: MonitorWriteAction
    switch event {
    case .key(let key, let modifiers):
      action = write.handle(key, modifiers: modifiers, copyBuffer: &copyBuffer)
    case .paste(let text):
      action = write.paste(text)
    case .pasteRejected(let reason):
      action = .rejected(reason == .tooLarge ? "Paste exceeds 16 KiB." : "Unable to paste this text.")
    default: return .none
    }

    switch action {
    case .ignored: return .none
    case .redraw: break
    case .edited: write.edited()
    case .dismiss: raftOverlay = nil
    case .rejected(let message): write.failure = message
    case .submit: submit(write)
    }
    return .redraw
  }

  private func submit(_ write: MonitorRaftWrite) {
    guard let command = write.command() else { return }
    let action = MonitorRaftAction(id: UUID(), operation: .put(command))
    if raftRequests.publish(action) == .accepted {
      write.edited()
      write.pending = action.id
    } else {
      write.failure = "Raft is busy. Retry with :w."
    }
  }

  private func receiveRaftAction(_ result: MonitorRaftAction.Result) {
    switch raftOverlay {
    case .inspection(var inspection) where inspection.pending == result.id:
      inspection.pending = nil
      switch result.outcome {
      case .inspection(let reply): inspection.receive(reply)
      case .failure(let message): inspection.failure = message
      case .committed, .workerConfigured: break
      }
      raftOverlay = .inspection(inspection)
    case .write(let write) where write.pending == result.id:
      write.pending = nil
      switch result.outcome {
      case .committed(let index): write.committed = index
      case .failure(let message): write.failure = message
      case .inspection, .workerConfigured: break
      }
    case .membership(var membership):
      guard case .pending(let change, let id) = membership.phase, id == result.id else { return }
      switch result.outcome {
      case .committed(let index): membership.phase = .removed(index)
      case .workerConfigured: membership.phase = .workerConfigured
      case .failure(let message): membership.phase = .failed(change, message)
      case .inspection: return
      }
      raftOverlay = .membership(membership)
    default: break
    }
  }

  borrowing func render(in size: TerminalSize) -> some Block {
    MonitorView(model: model, size: size, raftOverlay: raftOverlay, tabHits: tabHits)
  }
}
