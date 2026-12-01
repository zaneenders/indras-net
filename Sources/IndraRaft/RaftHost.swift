import Foundation
import NIOCore
import OrderedCollections
import RaftCore
import TCPActorSystem
import _NIOFileSystem


enum RaftRequest: Codable, Sendable {
  case get(key: String)
  case put(key: String, value: RaftValue, requestID: UUID)
  case delete(key: String, requestID: UUID)
  case replaceVoter(retired: UUID, replacement: UUID)
  case status
}

package struct RaftStatus: Codable, Sendable, Equatable {
  package static let serviceName = "indra.raft.v1"
  package let node: String
  package let term: UInt64
  package let commitIndex: UInt64
  package let appliedIndex: UInt64
  package let voters: Int
  package let readers: Int
  package let group: String
  package let role: String
  package let leader: String?
  package let snapshotIndex: UInt64
  package let configuration: RaftConfigurationStatus?
}

package struct RaftConfigurationStatus: Codable, Sendable, Equatable {
  package let voters: [String]
  package let previousVoters: [String]?
  package let readers: [String]
}

struct RaftWriteResult: Codable, Sendable, Equatable {
  let requestID: UUID
  let index: UInt64
  let removed: Bool?
}

enum RaftReply: Codable, Sendable, Equatable {
  case value(RaftValue?)
  case applied(RaftWriteResult)
  case voterReplaced
  case status(RaftStatus)
  case client(String)
  case notLeader(String?)
}

enum VoterReplacementError: String, CodableRPCError, CustomStringConvertible {
  case sameVoter = "Specify two distinct voter UUIDs"
  case retiredIsNotVoter = "The retired UUID must identify a current Raft voter"
  case replacementIsNotReader = "The replacement must first join the Raft group as a reader"
  case readerNotCaughtUp = "The replacement has yet to catch up with the Raft log"
  case changeInProgress = "Another Raft membership change is in progress"
  case invalidConfiguration = "The Raft voter replacement exceeds the supported membership limits"

  var description: String { rawValue }
}

enum RaftStartMode: Sendable {
  case bootstrap
  case discover
  case join(PeerId)
}

actor RaftHost {
  private enum Lifecycle {
    case running, failed, closed
  }

  private typealias Replication = (rpcID: UInt64, task: Task<Void, Never>)

  private struct IncomingSnapshot {
    let leader: PeerId
    let term: Term
    let index: LogIndex
    let indexTerm: Term
    let size: UInt64
    let checksum: Data
    var draft: RaftSnapshotFile.Draft
    var lastProgress: ContinuousClock.Instant

    init(_ request: InstallSnapshot.Args, draft: RaftSnapshotFile.Draft, now: ContinuousClock.Instant) {
      leader = request.leaderId
      term = request.term
      index = request.lastIncludedIndex
      indexTerm = request.lastIncludedTerm
      size = request.totalLength
      checksum = request.checksum
      self.draft = draft
      self.lastProgress = now
    }

    func matches(_ request: InstallSnapshot.Args) -> Bool {
      leader == request.leaderId && term == request.term && index == request.lastIncludedIndex
        && indexTerm == request.lastIncludedTerm && size == request.totalLength && checksum == request.checksum
    }
  }

  static let snapshotInterval: LogIndex = 256
  static let inspectionPageSize = 8
  static let snapshotRetryDelay: Duration = .seconds(5)
  private static let snapshotIdleTimeout: Duration = .seconds(60)
  private static let timing = NodeTiming(
    heartbeatIntervalMs: 100, electionTimeoutMinMs: 750, electionTimeoutMaxMs: 1_500)

  let group: String
  private let storage: RaftStorage
  private let beforeSnapshotCommit: (@Sendable () async throws -> Void)?
  private var instance: Instance
  private var persisted: PersistentState
  private var snapshot: RaftSnapshotFile?
  private var compaction: Task<RaftSnapshotFile, any Error>?
  private var incoming: IncomingSnapshot?
  private var receivingSnapshot = false
  private var retryCompactionAfter: ContinuousClock.Instant?
  private var retryInstallAfter: ContinuousClock.Instant?
  private var nextSnapshotAt: LogIndex
  private var lifecycle = Lifecycle.running
  private var inTransition = false
  private var waiters: [CheckedContinuation<Void, Never>] = []
  private var transport: RaftTransport?
  private var timer: Task<Void, Never>?
  private var timerID: UInt64 = 0
  private var nextRPC: UInt64 = 0
  private var lastEvent = ContinuousClock.now
  private var replication: [PeerId: Replication] = [:]
  private var snapshotTransfers: [PeerId: Replication] = [:]
  private var joining: Task<Void, Never>?

  private init(
    storage: RaftStorage, instance: Instance, persisted: PersistentState, snapshot: RaftSnapshotFile?, group: String,
    beforeSnapshotCommit: (@Sendable () async throws -> Void)?
  ) {
    self.storage = storage
    self.beforeSnapshotCommit = beforeSnapshotCommit
    self.instance = instance
    self.persisted = persisted
    self.group = group
    self.snapshot = snapshot
    self.nextSnapshotAt = Self.snapshotDeadline(after: instance.logBaseIndex)
  }

  static func open(
    in directory: FilePath, node: String, cluster: String, mode: RaftStartMode,
    beforeSnapshotCommit: (@Sendable () async throws -> Void)?
  ) async throws -> Self {
    let storage = try await RaftStorage.open(in: directory, node: node, cluster: cluster)
    do {
      let (state, applied, snapshot) = try await storage.load()
      guard state.currentTerm < Term.max else { throw RaftServiceError.invalidState }
      let initial: ClusterMembership
      if let saved = state.initialMembership {
        guard saved.voters.count == 1 else { throw RaftServiceError.wrongReplica }
        if case .join(let group) = mode, group != saved.voters.first { throw RaftServiceError.wrongReplica }
        initial = saved
      } else {
        let empty = state.currentTerm == 0 && state.commitIndex == 0 && state.log.count == 1
        let origin: PeerId
        switch mode {
        case .bootstrap:
          origin = node
        case .discover:
          guard !empty else { throw RaftServiceError.discoveringGroup }
          origin = node
        case .join(let group):
          guard empty, group != node else { throw RaftServiceError.wrongReplica }
          origin = group
        }
        initial = ClusterMembership(voters: OrderedSet([origin]), oldVoters: nil, readers: [], retiredVoters: [])
      }
      for index in (applied + 1)..<(state.commitIndex + 1) {
        _ = try await storage.apply(state.log[Int(index - state.logBaseIndex)], at: index, beforeCommit: nil)
      }
      let instance = Instance(
        id: node, peers: [], role: .follower, currentTerm: state.currentTerm, votedFor: state.votedFor,
        votes: [:], commitIndex: state.commitIndex, lastApplied: state.commitIndex, log: state.log,
        logBaseIndex: state.logBaseIndex, snapshot: state.snapshot, initialMembership: initial,
        timing: timing, rng: SystemRandomNumberGenerator())
      let host = Self(
        storage: storage, instance: instance, persisted: state, snapshot: snapshot, group: initial.voters[0],
        beforeSnapshotCommit: beforeSnapshotCommit)
      try await host.initialize()
      return host
    } catch {
      try? await storage.close()
      throw error
    }
  }

  private func initialize() async throws {
    if instance.membership.hasQuorum([instance.id]) {
      let effects = instance.onTimerTick()
      try await process(effects)
    } else if persisted.initialMembership == nil {
      try await process([.persist])
    }
  }

  func start(transport: RaftTransport) {
    guard lifecycle == .running, self.transport == nil else { return }
    self.transport = transport
    reschedule(after: instance.getNextDelay())
    tryJoin()
  }

  func execute(_ request: RaftRequest) async throws -> RaftReply {
    let plan = try await prepare(request)
    switch plan {
    case .complete(let reply): return reply
    case .write(let id, let command, let term): return try await waitForWrite(id: id, command: command, term: term)
    case .read(let key, let index, let term): return try await waitForRead(key: key, index: index, term: term)
    case .replaceVoter(let retired, let replacement):
      return try await replaceVoter(retired: retired, replacement: replacement)
    }
  }

  private enum Plan: Sendable {
    case complete(RaftReply)
    case write(UUID, Data, Term)
    case read(String, LogIndex, Term)
    case replaceVoter(PeerId, PeerId)
  }

  private func prepare(_ request: RaftRequest) async throws -> Plan {
    await acquireTransition()
    defer { releaseTransition() }
    try Task.checkCancellation()
    try requireRunning()
    if case .status = request {
      let committed = instance.committedMembership
      return .complete(.status(RaftStatus(
        node: instance.id, term: instance.currentTerm, commitIndex: instance.commitIndex,
        appliedIndex: instance.lastApplied, voters: committed.voters.count, readers: committed.readers.count,
        group: group, role: String(describing: instance.role), leader: instance.leaderId,
        snapshotIndex: instance.logBaseIndex,
        configuration: RaftConfigurationStatus(membership: committed))))
    }
    guard instance.role == .leader, instance.membership.allVoters.contains(instance.id) else {
      return .complete(.notLeader(instance.leaderId))
    }
    switch request {
    case .get(let key):
      if instance.membership.hasQuorum([instance.id]) {
        return .complete(.value(try await storage.value(for: key)))
      }
      let effects = instance.proposeReadBarrier()
      guard !effects.isEmpty else { return .complete(.notLeader(nil)) }
      try await process(effects)
      return .read(key, instance.lastLogIndex, instance.currentTerm)
    case .put(let key, let value, let id):
      return try await submit(.put(key: key, value: value), id: id)
    case .delete(let key, let id):
      return try await submit(.delete(key: key), id: id)
    case .replaceVoter(let retired, let replacement):
      return .replaceVoter(retired.uuidString, replacement.uuidString)
    case .status:
      throw RaftServiceError.invalidState
    }
  }

  func inspectLog(before: LogIndex?) async throws -> RaftLogPage {
    await acquireTransition()
    defer { releaseTransition() }
    try Task.checkCancellation()
    try requireRunning()
    let base = instance.logBaseIndex
    let end = before.map { boundary in min(boundary, instance.lastLogIndex + 1) } ?? (instance.lastLogIndex + 1)
    let available = Int(end > base ? end - base - 1 : 0)
    let start = available - min(available, Self.inspectionPageSize)
    let entries = try instance.log.dropFirst(1)[(start + 1)..<(available + 1)].enumerated().map { offset, entry in
      let operation: RaftLogRecord.Operation
      if let membership = entry.membership {
        operation = .membership(.init(membership: membership))
      } else if entry.isNoOp {
        operation = .noOp
      } else {
        switch try JSONDecoder().decode(RaftMutation.self, from: entry.command) {
        case .put(let key, let value): operation = .put(key: key, value: value)
        case .delete(let key): operation = .delete(key: key)
        }
      }
      return RaftLogRecord(index: base + UInt64(start + offset + 1), term: entry.term, operation: operation)
    }
    return RaftLogPage(
      compactedThrough: base, lastIndex: instance.lastLogIndex, commitIndex: instance.commitIndex,
      appliedIndex: instance.lastApplied, entries: Array(entries.reversed()),
      olderBefore: start == 0 ? nil : entries.first?.index)
  }

  func inspectSnapshot(cursor: RaftSnapshotCursor?) async throws -> RaftSnapshotPage? {
    guard let (snapshot, file) = try await openInspectionSnapshot(at: cursor?.index) else { return nil }
    defer { try? await withTaskCancellationShield { try await file.close() } }
    return try await snapshot.page(from: file, cursor: cursor, limit: Self.inspectionPageSize)
  }

  private func openInspectionSnapshot(at index: LogIndex?) async throws -> (RaftSnapshotFile, ReadFileHandle)? {
    await acquireTransition()
    defer { releaseTransition() }
    try Task.checkCancellation()
    try requireRunning()
    if let index, snapshot?.boundary.index != index { throw RaftServiceError.snapshotChanged }
    guard let snapshot else { return nil }
    return (snapshot, try await storage.openSnapshotHandle(snapshot.image))
  }

  private func submit(_ mutation: RaftMutation, id: UUID) async throws -> Plan {
    let command = try mutation.encode()
    if let receipt = try await storage.receipt(for: id) {
      return .complete(try Self.reply(id: id, command: command, receipt: receipt))
    }
    let identity = RequestIdentity(client: id.uuidString, requestId: 0)
    if let pending = instance.log.first(where: { $0.request == identity }), pending.command != command {
      throw RaftServiceError.requestConflict
    }
    guard instance.lastLogIndex < LogIndex.max - 1 else { throw RaftServiceError.invalidState }
    let entry = LogEntry(term: instance.currentTerm, command: command, request: identity, isNoOp: false)
    try RaftStorage.validate(mutation, entry: entry, at: instance.lastLogIndex + 1)
    let actions = instance.receiveClientSubmit(
      identity.client, .init(requestId: identity.requestId, command: command, traceHeaders: [:]))
    let effects = try actions.compactMap { action -> TimerDirective? in
      switch action {
      case .persist: return .persist
      case .apply(let entry, let index): return .apply(entry: entry, atIndex: index)
      case .sendAppendEntry(let peer, let args): return .sendAppendEntry(to: peer, args: args)
      case .clientWriteAppended: return nil
      case .sendClientSubmitReply(_, let reply):
        if reply.status == .commandTooLarge { throw RaftServiceError.commandTooLarge }
        throw RaftServiceError.invalidState
      }
    }
    try await process(effects)
    return .write(id, command, instance.currentTerm)
  }

  private static func reply(id: UUID, command: Data, receipt: RaftReceipt) throws -> RaftReply {
    guard receipt.matches(command) else { throw RaftServiceError.requestConflict }
    return .applied(RaftWriteResult(requestID: id, index: receipt.index, removed: receipt.removed))
  }

  private func waitForWrite(id: UUID, command: Data, term: Term) async throws -> RaftReply {
    let deadline = ContinuousClock.now.advanced(by: .seconds(2))
    repeat {
      if let reply = try await writeResult(id: id, command: command, term: term) { return reply }
      try await Task.sleep(for: .milliseconds(20))
    } while ContinuousClock.now < deadline
    return .notLeader(nil)
  }

  private func writeResult(id: UUID, command: Data, term: Term) async throws -> RaftReply? {
    await acquireTransition()
    defer { releaseTransition() }
    try requireRunning()
    if let receipt = try await storage.receipt(for: id) { return try Self.reply(id: id, command: command, receipt: receipt) }
    if instance.role != .leader || term != instance.currentTerm { return .notLeader(instance.leaderId) }
    return nil
  }

  private func waitForRead(key: String, index: LogIndex, term: Term) async throws -> RaftReply {
    let deadline = ContinuousClock.now.advanced(by: .seconds(2))
    repeat {
      if let reply = try await readResult(key: key, index: index, term: term) { return reply }
      try await Task.sleep(for: .milliseconds(20))
    } while ContinuousClock.now < deadline
    return .notLeader(nil)
  }

  private func readResult(key: String, index: LogIndex, term: Term) async throws -> RaftReply? {
    await acquireTransition()
    defer { releaseTransition() }
    try requireRunning()
    guard instance.role == .leader, term == instance.currentTerm else { return .notLeader(instance.leaderId) }
    guard instance.lastApplied >= index else { return nil }
    return .value(try await storage.value(for: key))
  }

  private enum ReplacementProgress {
    case waitingForReader
    case pending
    case reply(RaftReply)
  }

  private func replaceVoter(retired: PeerId, replacement: PeerId) async throws -> RaftReply {
    guard retired != replacement else { throw VoterReplacementError.sameVoter }
    let deadline = ContinuousClock.now.advanced(by: .seconds(2))
    var progress: ReplacementProgress
    repeat {
      progress = try await replacementProgress(retired: retired, replacement: replacement)
      if case .reply(let reply) = progress { return reply }
      try await Task.sleep(for: .milliseconds(20))
    } while ContinuousClock.now < deadline
    if case .waitingForReader = progress { throw VoterReplacementError.readerNotCaughtUp }
    return .notLeader(nil)
  }

  private func replacementProgress(retired: PeerId, replacement: PeerId) async throws -> ReplacementProgress {
    await acquireTransition()
    defer { releaseTransition() }
    try Task.checkCancellation()
    try requireRunning()

    let committed = instance.committedMembership
    if !committed.isJoint, committed.retiredVoters.contains(retired), committed.voters.contains(replacement) {
      return .reply(.voterReplaced)
    }
    guard instance.role == .leader else { return .reply(.notLeader(instance.leaderId)) }

    let current = instance.membership
    if let previousVoters = current.oldVoters ?? committed.oldVoters {
      guard previousVoters.subtracting(current.voters) == [retired],
        current.voters.subtracting(previousVoters) == [replacement]
      else { throw VoterReplacementError.changeInProgress }
      return .pending
    }
    guard committed.voters.contains(retired) else { throw VoterReplacementError.retiredIsNotVoter }
    guard committed.readers.contains(replacement) else { throw VoterReplacementError.replacementIsNotReader }

    var proposed = instance
    let effects: [TimerDirective]
    do {
      effects = try proposed.changeMembership(to: committed.voters.subtracting([retired]).union([replacement]))
    } catch MembershipChangeError.readerNotCaughtUp {
      return .waitingForReader
    } catch MembershipChangeError.changeInProgress {
      throw VoterReplacementError.changeInProgress
    } catch MembershipChangeError.invalidConfiguration {
      throw VoterReplacementError.invalidConfiguration
    }
    guard let entry = proposed.log.last else { throw RaftServiceError.invalidState }
    try RaftStorage.validateLog(entry, index: proposed.lastLogIndex)
    instance = proposed
    try await process(effects)
    return .pending
  }

  func admit(_ peer: PeerId) async throws -> Bool {
    await acquireTransition()
    defer { releaseTransition() }
    try requireRunning()
    let configuration = instance.membership
    guard instance.role == .leader, !configuration.retiredVoters.contains(peer) else { return false }
    if configuration.members.contains(peer) { return true }
    var proposed = instance
    let effects: [TimerDirective]
    do {
      effects = try proposed.addReader(peer)
    } catch MembershipChangeError.changeInProgress {
      return false
    }
    guard let entry = proposed.log.last else { throw RaftServiceError.invalidState }
    try RaftStorage.validateLog(entry, index: proposed.lastLogIndex)
    instance = proposed
    try await process(effects)
    return true
  }

  func vote(_ request: RequestVote.Args) async throws -> RequestVote.Reply {
    await acquireTransition()
    defer { releaseTransition() }
    try requireRunning()
    guard request.term < Term.max else { throw RaftServiceError.invalidState }
    advanceClock()
    var reply: RequestVote.Reply?
    let effects = instance.receiveRequestVote(request.candidateId, request).compactMap { action -> TimerDirective? in
      switch action {
      case .persist: return .persist
      case .scheduleNext(let delay): return .scheduleNext(delay: delay)
      case .sendRequestVoteReply(_, let term, let granted):
        reply = RequestVote.Reply(granted: granted, term: term)
        return nil
      }
    }
    try await process(effects)
    guard let reply else { throw RaftServiceError.invalidState }
    return reply
  }

  func append(_ request: AppendEntries.Args) async throws -> AppendEntries.Reply {
    // Keep processing heartbeats from the accepted leader during snapshot I/O when they can only reset the timer.
    let duringSnapshot =
      receivingSnapshot && request.term == instance.currentTerm
      && request.leaderId == instance.leaderId && request.entries.isEmpty
      && instance.lastApplied == instance.commitIndex
      && (min(request.leaderCommit, request.prevLogIndex) <= instance.commitIndex
        || instance.term(at: request.prevLogIndex) != request.prevLogTerm)
    if !duringSnapshot { await acquireTransition() }
    defer { if !duringSnapshot { releaseTransition() } }
    try requireRunning()
    guard request.term < Term.max, request.prevLogIndex < LogIndex.max - LogIndex(request.entries.count) else {
      throw RaftServiceError.invalidState
    }
    advanceClock()
    var reply: AppendEntries.Reply?
    var delay: Duration?
    let effects = instance.receiveAppendEntries(request.leaderId, request).compactMap { action -> TimerDirective? in
      switch action {
      case .persist: return .persist
      case .scheduleNext(let next):
        delay = next
        return nil
      case .apply(let entry, let index): return .apply(entry: entry, atIndex: index)
      case .sendAppendEntriesReply(_, let term, let success, let prefix):
        reply = AppendEntries.Reply(term: term, success: success, rpcId: request.rpcId, compactedPrefix: prefix)
        return nil
      }
    }
    if duringSnapshot {
      precondition(effects.isEmpty)
    } else {
      try await process(effects)
    }
    if let delay { reschedule(after: delay) }
    guard let reply else { throw RaftServiceError.invalidState }
    return reply
  }

  func install(
    _ args: InstallSnapshot.Args, now: @Sendable () -> ContinuousClock.Instant
  ) async throws -> InstallSnapshot.Reply {
    await acquireTransition()
    defer { releaseTransition() }
    try requireRunning()
    guard args.term < Term.max, args.lastIncludedIndex < LogIndex.max - 1,
      args.totalLength > 0, args.totalLength <= UInt64(Int64.max),
      !args.data.isEmpty, args.data.count <= RaftTransport.snapshotChunkBytes,
      args.offset <= args.totalLength, UInt64(args.data.count) <= args.totalLength - args.offset,
      args.checksum.count == InstallSnapshot.Args.checksumLength
    else { throw RaftServiceError.invalidState }
    await discardExpiredIncomingSnapshot(at: now())
    advanceClock()
    guard instance.receiveInstallSnapshot(args) else { return snapshotReply(args, next: 0, installed: false) }
    let delay = instance.getNextDelay()
    try await process(persisted.currentTerm == instance.currentTerm
      ? [.scheduleNext(delay: delay)] : [.persist, .scheduleNext(delay: delay)])
    if args.lastIncludedIndex <= instance.commitIndex {
      let covered = args.lastIncludedIndex < instance.logBaseIndex
        || instance.term(at: args.lastIncludedIndex) == args.lastIncludedTerm
      return snapshotReply(args, next: covered ? args.totalLength : 0, installed: covered)
    }
    if let retryInstallAfter, now() < retryInstallAfter { throw RaftServiceError.insufficientSnapshotSpace }
    retryInstallAfter = nil
    receivingSnapshot = true
    defer { receivingSnapshot = false }
    do {
      return try await receiveSnapshotChunk(args, now: now)
    } catch where RaftStorage.isSnapshotSpaceError(error) {
      retryInstallAfter = now() + Self.snapshotRetryDelay
      reschedule(after: instance.getNextDelay())
      throw RaftServiceError.insufficientSnapshotSpace
    }
  }

  private func receiveSnapshotChunk(
    _ args: InstallSnapshot.Args, now: @Sendable () -> ContinuousClock.Instant
  ) async throws -> InstallSnapshot.Reply {
    if incoming?.matches(args) != true {
      guard args.offset == 0 else { return snapshotReply(args, next: 0, installed: false) }
      await discardIncomingSnapshot()
      try await storage.requireSnapshotSpace(for: args.totalLength)
      let draft = try await storage.createSnapshotDraft()
      incoming = IncomingSnapshot(args, draft: draft, now: now())
    }
    guard var staged = incoming else { throw RaftServiceError.invalidState }
    incoming = nil
    do {
      if args.offset == UInt64(staged.draft.length) {
        try await staged.draft.append(ByteBuffer(bytes: args.data))
        staged.lastProgress = now()
      }
    } catch {
      await storage.discardSnapshotDraft(staged.draft)
      throw error
    }
    let count = UInt64(staged.draft.length)
    guard count == args.totalLength else {
      incoming = staged
      return snapshotReply(args, next: count, installed: false)
    }
    return try await withTaskCancellationShield { try await installSnapshot(staged.draft, request: args) }
  }

  private func installSnapshot(
    _ draft: RaftSnapshotFile.Draft, request: InstallSnapshot.Args
  ) async throws -> InstallSnapshot.Reply {
    let image = draft.image()
    let received: RaftSnapshotFile
    do {
      guard image.checksum == request.checksum else { throw RaftServiceError.invalidState }
      try await storage.sealSnapshotDraft(draft)
      received = try await storage.withSnapshotHandle(image) { try await RaftSnapshotFile.read(image, from: $0) }
      guard received.boundary.index == request.lastIncludedIndex, received.boundary.term == request.lastIncludedTerm
      else { throw RaftServiceError.invalidState }
    } catch {
      await storage.discardSnapshotDraft(draft)
      throw error
    }
    var proposed = instance
    guard proposed.installSnapshot(received.boundary.consensusSnapshot) else {
      await storage.discardSnapshot(image.id)
      return snapshotReply(request, next: 0, installed: false)
    }
    do {
      try await publishSnapshot(.install(received), instance: proposed)
    } catch RaftServiceError.invalidState {
      await storage.discardSnapshot(image.id)
      throw RaftServiceError.invalidState
    } catch RaftServiceError.insufficientSnapshotSpace {
      throw RaftServiceError.insufficientSnapshotSpace
    } catch {
      fail()
      throw error
    }
    // Invalidate any election timer that expired while the final install held the transition.
    reschedule(after: instance.getNextDelay())
    return snapshotReply(request, next: UInt64(image.length), installed: true)
  }

  private func discardIncomingSnapshot() async {
    if let incoming {
      self.incoming = nil
      await storage.discardSnapshotDraft(incoming.draft)
    }
  }

  private func discardExpiredIncomingSnapshot(at now: ContinuousClock.Instant) async {
    if let incoming, incoming.lastProgress.duration(to: now) >= Self.snapshotIdleTimeout {
      await discardIncomingSnapshot()
    }
  }

  private func snapshotReply(_ args: InstallSnapshot.Args, next: UInt64, installed: Bool) -> InstallSnapshot.Reply {
    .init(
      term: instance.currentTerm, rpcId: args.rpcId, lastIncludedIndex: args.lastIncludedIndex,
      nextOffset: next, installed: installed)
  }

  func stop() async {
    await acquireTransition()
    defer { releaseTransition() }
    guard lifecycle != .closed else { return }
    lifecycle = .closed
    timer?.cancel()
    joining?.cancel()
    cancelReplication()
    transport = nil
    if let compaction {
      compaction.cancel()
      if case .success(let file) = await compaction.result { await storage.discardSnapshot(file.image.id) }
      self.compaction = nil
    }
    await discardIncomingSnapshot()
    try? await storage.close()
  }

  private func requireRunning() throws {
    guard lifecycle == .running else { throw RaftServiceError.stopped }
  }

  private func advanceClock() {
    let now = ContinuousClock.now
    instance.elapse(lastEvent.duration(to: now))
    lastEvent = now
  }

  private func process(_ effects: [TimerDirective]) async throws {
    if instance.role != .leader { cancelReplication() }
    do {
      try await withTaskCancellationShield {
        for effect in effects {
          switch effect {
          case .persist:
            let state = instance.persistentState
            try await storage.persist(state, replacing: persisted, snapshot: nil, beforeCommit: nil)
            persisted = state
          case .apply(let entry, let index):
            _ = try await storage.apply(entry, at: index, beforeCommit: nil)
          case .scheduleNext(let delay): reschedule(after: delay)
          case .requestVote(let peer, let request): requestVote(from: peer, request: request)
          case .sendAppendEntry(let peer, let request): replicate(to: peer, request: request)
          }
        }
        if let incoming, incoming.term < instance.currentTerm || incoming.index <= instance.commitIndex {
          await discardIncomingSnapshot()
        }
        if instance.lastApplied >= nextSnapshotAt {
          try await beginCompaction()
        }
      }
    } catch {
      fail()
      throw error
    }
  }

  private func fail() {
    lifecycle = .failed
    timer?.cancel()
    joining?.cancel()
    cancelReplication()
    compaction?.cancel()
  }

  private static func snapshotDeadline(after index: LogIndex) -> LogIndex {
    index + min(snapshotInterval, LogIndex.max - index)
  }

  private func beginCompaction() async throws {
    guard compaction == nil else { return }
    if let retryCompactionAfter, ContinuousClock.now < retryCompactionAfter { return }
    retryCompactionAfter = nil
    let index = instance.lastApplied
    guard let term = instance.term(at: index) else { throw RaftServiceError.invalidState }
    let boundary = RaftSnapshotFile.Boundary(index: index, term: term, membership: instance.membership(at: index))
    let (pinned, pin) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
    let work = Task { [storage] in
      defer { pin.finish() }
      return try await storage.makeSnapshot(boundary: boundary, onPinned: { pin.finish() })
    }
    compaction = work
    Task { [weak self] in
      await self?.finishCompaction(await work.result)
    }
    // Hold transitions until the tree has pinned the applied state at this boundary.
    var iterator = pinned.makeAsyncIterator()
    _ = await iterator.next()
  }

  private func finishCompaction(_ result: Result<RaftSnapshotFile, any Error>) async {
    await acquireTransition()
    defer { releaseTransition() }
    guard compaction != nil else { return }
    compaction = nil
    guard lifecycle == .running else {
      if case .success(let file) = result { await storage.discardSnapshot(file.image.id) }
      return
    }
    do {
      let file = try result.get()
      guard file.boundary.index > instance.logBaseIndex else {
        await storage.discardSnapshot(file.image.id)
        return
      }
      var proposed = instance
      proposed.recordSnapshot(file.boundary.consensusSnapshot)
      proposed.compactLog()
      try await publishSnapshot(.compact(file), instance: proposed)
      if instance.lastApplied >= nextSnapshotAt {
        try await beginCompaction()
      }
    } catch where RaftStorage.isSnapshotSpaceError(error) {
      retryCompactionAfter = ContinuousClock.now + Self.snapshotRetryDelay
    } catch {
      fail()
    }
  }

  private func publishSnapshot(_ update: RaftStorage.SnapshotUpdate, instance proposed: Instance) async throws {
    let state = proposed.persistentState
    do {
      try await storage.persist(state, replacing: persisted, snapshot: update, beforeCommit: beforeSnapshotCommit)
    } catch where RaftStorage.isSnapshotSpaceError(error) {
      await storage.discardSnapshot(update.file.image.id)
      throw RaftServiceError.insufficientSnapshotSpace
    }
    let previous = snapshot
    switch update {
    case .compact:
      instance = proposed
    case .install(let file):
      // The transition holds the term and log stable while heartbeats refresh the live election timer.
      let installed = instance.installSnapshot(file.boundary.consensusSnapshot)
      precondition(installed)
    }
    persisted = state
    snapshot = update.file
    nextSnapshotAt = Self.snapshotDeadline(after: update.file.boundary.index)
    if let previous { await storage.discardSnapshot(previous.image.id) }
  }

  private func reschedule(after delay: Duration) {
    guard transport != nil else { return }
    timer?.cancel()
    timerID &+= 1
    let id = timerID
    let deadline = ContinuousClock.now.advanced(by: delay)
    timer = Task { [weak self] in
      do { try await ContinuousClock().sleep(until: deadline) } catch { return }
      await self?.tick(id: id)
    }
  }

  private func tick(id: UInt64) async {
    await acquireTransition()
    defer { releaseTransition() }
    guard lifecycle == .running, timerID == id, !Task.isCancelled else { return }
    await discardExpiredIncomingSnapshot(at: .now)
    guard instance.currentTerm < Term.max else {
      fail()
      return
    }
    advanceClock()
    tryJoin()
    let effects = instance.onTimerTick()
    do {
      try await process(effects)
      try await promote()
    } catch {}
  }

  private func tryJoin() {
    guard joining == nil, let transport else { return }
    let configuration = instance.membership
    guard !configuration.members.contains(instance.id), !configuration.retiredVoters.contains(instance.id) else {
      return
    }
    let id = instance.id
    let group = self.group
    joining = Task { [weak self] in
      await transport.join(peer: id, group: group)
      await self?.joinFinished()
    }
  }

  private func joinFinished() {
    joining = nil
  }

  private func requestVote(from peer: PeerId, request: RequestVote.Args) {
    guard let transport else { return }
    let group = self.group
    Task { [weak self] in
      guard let reply = try? await transport.vote(peer: peer, group: group, request: request) else { return }
      await self?.voteFinished(peer: peer, request: request, reply: reply)
    }
  }

  private func voteFinished(peer: PeerId, request: RequestVote.Args, reply: RequestVote.Reply) async {
    await acquireTransition()
    defer { releaseTransition() }
    guard lifecycle == .running, reply.term < Term.max else { return }
    advanceClock()
    let effects = instance.receiveRequestVoteReply(peer, request, reply).map { action -> TimerDirective in
      switch action {
      case .persist: .persist
      case .sendAppendEntry(let peer, let request): .sendAppendEntry(to: peer, args: request)
      case .scheduleNext(let delay): .scheduleNext(delay: delay)
      }
    }
    try? await process(effects)
  }

  private func replicate(to peer: PeerId, request: AppendEntries.Args) {
    guard instance.role == .leader, let transport else { return }
    if snapshotTransfers[peer] == nil, instance.needsSnapshot(for: peer), let snapshot {
      sendSnapshot(snapshot, to: peer, transport: transport)
    }
    guard replication[peer] == nil else { return }
    nextRPC &+= 1
    let group = self.group
    let args = request.withRPCId(nextRPC, traceHeaders: [:])
    let task = Task { [weak self] in
      let reply = try? await transport.append(peer: peer, group: group, request: args)
      await self?.appendFinished(peer: peer, request: args, reply: reply)
    }
    replication[peer] = (args.rpcId, task)
  }

  private func sendSnapshot(_ snapshot: RaftSnapshotFile, to peer: PeerId, transport: RaftTransport) {
    nextRPC &+= 1
    let group = self.group
    let args = InstallSnapshot.Args(
      term: instance.currentTerm, rpcId: nextRPC, leaderId: instance.id, lastIncludedIndex: snapshot.boundary.index,
      lastIncludedTerm: snapshot.boundary.term, offset: 0, totalLength: UInt64(snapshot.image.length),
      checksum: snapshot.image.checksum, data: Data())
    let task = Task { [weak self, storage] in
      let reply = try? await storage.withSnapshotHandle(snapshot.image) {
        try await transport.install(peer: peer, group: group, image: $0, request: args)
      }
      await self?.snapshotFinished(peer: peer, request: args, reply: reply)
    }
    snapshotTransfers[peer] = (args.rpcId, task)
  }

  private func cancelReplication() {
    for entry in replication.values { entry.task.cancel() }
    for entry in snapshotTransfers.values { entry.task.cancel() }
    replication.removeAll(keepingCapacity: true)
    snapshotTransfers.removeAll(keepingCapacity: true)
  }

  private func appendFinished(peer: PeerId, request: AppendEntries.Args, reply: AppendEntries.Reply?) async {
    await acquireTransition()
    defer { releaseTransition() }
    guard replication[peer]?.rpcID == request.rpcId else { return }
    replication.removeValue(forKey: peer)
    guard lifecycle == .running, let reply, reply.term < Term.max else { return }
    advanceClock()
    await replicationFinished(instance.receiveAppendEntriesReply(peer, request, reply))
  }

  private func snapshotFinished(peer: PeerId, request: InstallSnapshot.Args, reply: InstallSnapshot.Reply?) async {
    await acquireTransition()
    defer { releaseTransition() }
    guard snapshotTransfers[peer]?.rpcID == request.rpcId else { return }
    snapshotTransfers.removeValue(forKey: peer)
    guard lifecycle == .running, let reply, reply.term < Term.max else { return }
    advanceClock()
    await replicationFinished(instance.receiveInstallSnapshotReply(from: peer, sent: request, reply: reply))
  }

  private func replicationFinished(_ actions: [AppendEntries.Reply.Action]) async {
    let effects = actions.map { action -> TimerDirective in
      switch action {
      case .persist: .persist
      case .apply(let entry, let index): .apply(entry: entry, atIndex: index)
      case .sendAppendEntry(let peer, let request): .sendAppendEntry(to: peer, args: request)
      case .scheduleNext(let delay): .scheduleNext(delay: delay)
      }
    }
    do {
      try await process(effects)
      try await promote()
    } catch {}
  }

  private func promote() async throws {
    var proposed = instance
    let effects = proposed.promoteCaughtUpReaders()
    guard !effects.isEmpty else { return }
    guard let entry = proposed.log.last else { throw RaftServiceError.invalidState }
    try RaftStorage.validateLog(entry, index: proposed.lastLogIndex)
    instance = proposed
    try await process(effects)
  }

  // Persist and apply a transition before the next event can observe it.
  private func acquireTransition() async {
    if !inTransition {
      inTransition = true
    } else {
      await withCheckedContinuation { waiters.append($0) }
    }
  }

  private func releaseTransition() {
    if waiters.isEmpty {
      inTransition = false
    } else {
      waiters.removeFirst().resume()
    }
  }
}
