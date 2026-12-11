import BTree
import Foundation
import IndraRuntime
import NIOCore
import OrderedCollections
import RaftCore
import _NIOFileSystem

enum RaftRequest: Codable, Sendable {
  case commitBatch(StoreBatch, requestID: UUID)
  case recordBlob(BlobRef, nodeID: UUID, targetCopies: Int, requestID: UUID)
  case blobReplicas(String)
  case blobInventory(UUID, after: StateCursor?, limit: Int)
  case jobMutation(JobMutation, requestID: UUID)
  case jobStatus(UUID)
  case jobSummary(UUID)
  case jobs(queue: String, after: UUID?)
  case prepareClaim(JobCapability, workerID: UUID)
  case jobTime
  case get(key: String)
  case values([String])
  case scan(Range<String>, after: StateCursor?, limit: Int)
  case put(key: String, value: RaftValue, requestID: UUID)
  case delete(key: String, requestID: UUID)
  case changeMembership(MembershipChange, requestID: UUID)
  case isMember(UUID)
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
  package let bootstrapNode: String
  package let role: String
  package let leader: String?
  package let snapshotIndex: UInt64
  package let configuration: RaftConfigurationStatus?

  package var store: RaftStoreIdentity { .init(storeID: group, bootstrapNode: bootstrapNode) }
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
  case membershipPending
  case membershipTimedOut(UUID)
  case store(StoreOutcome)
  case job(StoredJob?, [JobAttempt])
  case jobSummary(JobSummary?)
  case jobs([StoredJob], next: UUID?)
  case candidate(JobMutation?)
  case jobTime(Int64)
  case value(RaftValue?)
  case values([String: StateValue])
  case page(StatePage)
  case blobReplicas(BlobReplicas?)
  case blobInventory(BlobInventoryPage)
  case applied(RaftWriteResult)
  case isMember(Bool)
  case status(RaftStatus)
  case client(String)
  case notLeader(String?)

  func writeResult(for id: UUID) throws -> RaftWriteResult {
    switch self {
    case .applied(let result) where result.requestID == id: return result
    case .membershipTimedOut(id): throw StoreMembershipError.timedOut
    default: throw IndraError("Unexpected daemon response")
    }
  }
}

enum RaftStartMode: Sendable {
  case bootstrap
  case join(PeerId)
}

actor RaftHost {
  private enum Lifecycle {
    case running, failed, closed
  }

  private typealias Replication = (rpcID: UInt64, task: Task<Void, Never>)
  private enum AppendSlot: Hashable {
    case entries(PeerId)
    case heartbeat(PeerId)
  }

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
  private static let maximumBodyLookupsPerAppend = 32
  private static let timing = NodeTiming(
    heartbeatIntervalMs: 100, electionTimeoutMinMs: 750, electionTimeoutMaxMs: 1_500)

  let identity: RaftIdentity
  private let storage: RaftStorage
  private let beforeSnapshotCommit: (@Sendable () async throws -> Void)?
  private var instance: Instance
  private var persisted: PersistentState
  private var snapshot: RaftSnapshotFile?
  private var hasCompactedLog: Bool
  private var compaction: Task<RaftSnapshotFile, any Error>?
  private var incoming: IncomingSnapshot?
  private var receivingSnapshot = false
  private var retryCompactionAfter: ContinuousClock.Instant?
  private var retryInstallAfter: ContinuousClock.Instant?
  private var nextSnapshotAt: LogIndex
  private var lifecycle = Lifecycle.running
  private var inTransition = false
  private var transitionWaiters: OrderedDictionary<UUID, CheckedContinuation<Bool, Never>> = [:]
  private var transport: RaftTransport?
  private var timer: Task<Void, Never>?
  private var timerID: UInt64 = 0
  private var jobScheduler: Task<Void, Never>?
  private var schedulerTerm: Term?
  private var pendingClaims: [LogIndex: UUID] = [:]
  private var scheduledJobDeadline: Int64?
  private var jobWaiters: [UUID: AsyncStream<Void>.Continuation] = [:]
  private var nextRPC: UInt64 = 0
  private var lastEvent = ContinuousClock.now
  private var diagnostics = RaftDiagnostics()
  private var replication: [AppendSlot: Replication] = [:]
  private var snapshotTransfers: [PeerId: Replication] = [:]

  private init(
    storage: RaftStorage, instance: Instance, persisted: PersistentState, snapshot: RaftSnapshotFile?,
    identity: RaftIdentity,
    beforeSnapshotCommit: (@Sendable () async throws -> Void)?
  ) {
    self.storage = storage
    self.beforeSnapshotCommit = beforeSnapshotCommit
    self.instance = instance
    self.persisted = persisted
    self.identity = identity
    self.snapshot = snapshot
    self.hasCompactedLog = snapshot != nil
    self.nextSnapshotAt = Self.snapshotDeadline(after: instance.logBaseIndex)
  }

  static func open(
    in directory: FilePath, node: String, cluster: String, storeID: String, mode: RaftStartMode,
    beforeSnapshotCommit: (@Sendable () async throws -> Void)?
  ) async throws -> Self {
    let storage = try await RaftStorage.open(in: directory, node: node, cluster: cluster, storeID: storeID)
    do {
      let (state, applied, snapshot) = try await storage.load()
      guard state.currentTerm < Term.max else { throw RaftServiceError.invalidState }
      let initial: ClusterMembership
      if let saved = state.initialMembership {
        guard saved.voters.count == 1 else { throw RaftServiceError.wrongReplica }
        if case .join(let origin) = mode, origin != saved.voters.first { throw RaftServiceError.wrongReplica }
        initial = saved
      } else {
        let empty = state.currentTerm == 0 && state.commitIndex == 0 && state.log.count == 1
        let origin: PeerId
        switch mode {
        case .bootstrap:
          origin = node
        case .join(let bootstrap):
          guard empty, bootstrap != node else { throw RaftServiceError.wrongReplica }
          origin = bootstrap
        }
        initial = ClusterMembership(
          voters: OrderedSet([origin]), oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
      }
      for index in (applied + 1)..<(state.commitIndex + 1) {
        _ = try await storage.apply(state.log[Int(index - state.logBaseIndex)], at: index, beforeCommit: nil)
      }
      let instance = Instance(
        id: node, peers: [], role: .follower, currentTerm: state.currentTerm, votedFor: state.votedFor,
        votes: [:], commitIndex: state.commitIndex, lastApplied: state.commitIndex, log: state.log,
        logBaseIndex: state.logBaseIndex, snapshot: state.snapshot, initialMembership: initial,
        timing: timing, rng: SystemRandomNumberGenerator())
      let identity = RaftIdentity(cluster: cluster, storeID: storeID, bootstrapNode: initial.voters[0])
      let host = Self(
        storage: storage, instance: instance, persisted: state, snapshot: snapshot, identity: identity,
        beforeSnapshotCommit: beforeSnapshotCommit)
      try await host.initialize()
      return host
    } catch {
      try? await storage.close()
      throw error
    }
  }

  private func initialize() async throws {
    diagnostics.record("Replica started as \(instance.role)", term: instance.currentTerm, peer: nil)
    if instance.membership.hasQuorum([instance.id]) {
      let effects = timerEffects()
      try await process(effects, bodies: [:])
    } else if persisted.initialMembership == nil {
      try await process([.persist], bodies: [:])
    }
  }

  func start(transport: RaftTransport) {
    guard lifecycle == .running, self.transport == nil else { return }
    self.transport = transport
    reschedule(after: instance.getNextDelay())
  }

  func execute(_ request: RaftRequest) async throws -> RaftReply {
    let plan = try await prepare(request)
    switch plan {
    case .complete(let reply): return reply
    case .write(let id, let command, let term): return try await waitForWrite(id: id, command: command, term: term)
    case .read(let query, let index, let term, let round):
      return try await waitForRead(query: query, index: index, term: term, round: round)
    case .waitForJob(let changes):
      try await Self.waitForJobChange(changes, until: .now + .seconds(1))
      return .candidate(nil)
    case .membership(let id, let digest, let term):
      return try await waitForMembership(id: id, digest: digest, term: term)
    }
  }

  private enum Plan: Sendable {
    case complete(RaftReply)
    case write(UUID, Data, Term)
    case read(ReadQuery, LogIndex, Term, ReadRound?)
    case waitForJob(AsyncStream<Void>)
    case membership(UUID, Data, Term)
  }

  private struct ReadRound: Sendable {
    let afterRPC: UInt64
    let membershipIndex: LogIndex
  }

  private enum ReadQuery: Sendable {
    case isMember(UUID)
    case value(String)
    case blobReplicas(String)
    case blobInventory(UUID, StateCursor?, Int)
    case values([String])
    case scan(Range<String>, StateCursor?, Int)
    case job(UUID)
    case jobSummary(UUID)
    case jobs(String, UUID?)
  }

  private func prepare(_ request: RaftRequest) async throws -> Plan {
    try await acquireRequestTransition()
    defer { releaseTransition() }
    try requireRunning()
    if case .status = request {
      let committed = instance.committedMembership
      return .complete(
        .status(
          RaftStatus(
            node: instance.id, term: instance.currentTerm, commitIndex: instance.commitIndex,
            appliedIndex: instance.lastApplied, voters: committed.voters.count, readers: committed.readers.count,
            group: identity.storeID, bootstrapNode: identity.bootstrapNode,
            role: String(describing: instance.role), leader: instance.leaderId,
            snapshotIndex: instance.logBaseIndex,
            configuration: RaftConfigurationStatus(membership: committed))))
    }
    guard instance.role == .leader, instance.membership.allVoters.contains(instance.id) else {
      return .complete(.notLeader(instance.leaderId))
    }
    switch request {
    case .recordBlob(let blob, let nodeID, let copies, let id):
      return try await submit(.recordBlob(blob, nodeID: nodeID, targetCopies: copies), id: id)
    case .blobReplicas(let sha256): return try await prepareRead(.blobReplicas(sha256))
    case .blobInventory(let nodeID, let cursor, let limit):
      return try await prepareRead(.blobInventory(nodeID, cursor, limit))
    case .get(let key): return try await prepareRead(.value(key))
    case .values(let keys): return try await prepareRead(.values(keys))
    case .scan(let range, let cursor, let limit): return try await prepareRead(.scan(range, cursor, limit))
    case .jobStatus(let id): return try await prepareRead(.job(id))
    case .jobSummary(let id): return try await prepareRead(.jobSummary(id))
    case .jobs(let queue, let after): return try await prepareRead(.jobs(queue, after))
    case .commitBatch(let batch, let requestID): return try await submit(.batch(batch), id: requestID)
    case .jobMutation(let mutation, let requestID): return try await submit(.job(mutation), id: requestID)
    case .jobTime: return .complete(.jobTime(Self.nowMilliseconds))
    case .prepareClaim(let capability, let workerID):
      let now = Self.nowMilliseconds
      guard try await storage.hasLeaseCapacity(),
        let job = try await storage.nextReady(
          queue: capability.queue, name: capability.name, version: capability.version),
        case .queued(let eligibleAt) = job.state, eligibleAt <= now,
        !pendingClaims.values.contains(job.submission.id)
      else { return .waitForJob(watchJobs()) }
      let deadline = JobLease.deadline(from: now, after: job.submission.attemptPolicy.initialMilliseconds)
      let claim = JobMutation.claim(
        jobID: job.submission.id, workerID: workerID, expectedAttempts: job.attempts, observedAt: now,
        expiresAt: min(deadline, JobLease.deadline(from: now, after: StoreClient.leaseMilliseconds)),
        attemptDeadline: deadline)
      return .complete(.candidate(claim))
    case .put(let key, let value, let id):
      return try await submit(.put(key: key, value: value), id: id)
    case .delete(let key, let id):
      return try await submit(.delete(key: key), id: id)
    case .changeMembership(let change, let id):
      return try await prepareMembershipChange(change, id: id)
    case .isMember(let id): return try await prepareRead(.isMember(id))
    case .status:
      throw RaftServiceError.invalidState
    }
  }

  func inspectLog(before: LogIndex?) async throws -> RaftLogPage {
    try await acquireRequestTransition()
    defer { releaseTransition() }
    try requireRunning()
    let base = instance.logBaseIndex
    let end = before.map { boundary in min(boundary, instance.lastLogIndex + 1) } ?? (instance.lastLogIndex + 1)
    let available = Int(end > base ? end - base - 1 : 0)
    let start = available - min(available, Self.inspectionPageSize)
    var entries: [RaftLogRecord] = []
    var bytes = 0
    let encoder = JSONEncoder()
    for offset in ((start + 1)..<(available + 1)).reversed() {
      try Task.checkCancellation()
      let record = try await inspectEntry(instance.log[offset], at: base + UInt64(offset))
      bytes += try encoder.encode(record).count + 1
      if bytes > RaftStorage.readPageBytes && !entries.isEmpty { break }
      entries.append(record)
    }
    return RaftLogPage(
      compactedThrough: base, lastIndex: instance.lastLogIndex, commitIndex: instance.commitIndex,
      appliedIndex: instance.lastApplied, entries: entries,
      olderBefore: entries.count == available ? nil : entries.last?.index)
  }

  func inspectDiagnostics(before: UInt64?) async throws -> RaftDiagnosticsPage {
    try await acquireRequestTransition()
    defer { releaseTransition() }
    try requireRunning()
    return diagnostics.page(before: before, state: .init(instance))
  }

  private func inspectEntry(_ entry: LogEntry, at index: LogIndex) async throws -> RaftLogRecord {
    let operation: RaftLogRecord.Operation
    var outcome: StoreOutcome?
    if let membership = entry.membership {
      operation = .membership(.init(membership: membership))
    } else if entry.isNoOp {
      operation = .noOp
    } else {
      switch try JSONDecoder().decode(LoggedMutation.self, from: entry.command) {
      case .recordBlob(let blob, let nodeID, let copies):
        outcome = try await inspectedOutcome(of: entry, at: index)
        operation = .recordBlob(sha256: blob.sha256, nodeID: nodeID, targetCopies: copies)
      case .put(let key, let reference):
        let value = try await storage.tree.withReadSnapshot { view in
          try await RaftStorage.readValue(.value(reference), in: view)
        }
        operation = .put(key: key, value: value)
      case .delete(let key): operation = .delete(key: key)
      case .batch(let batch):
        outcome = try await inspectedOutcome(of: entry, at: index)
        operation = .batch(writes: batch.writes.count, jobs: batch.jobs.count, jobIDs: batch.jobs.map(\.id))
      case .job(let mutation):
        outcome = try await inspectedOutcome(of: entry, at: index)
        operation = Self.inspectedJob(mutation)
      }
    }
    let result: String? =
      switch outcome {
      case .accepted: "accepted"
      case .claimed: "claimed"
      case .renewed: "renewed"
      case .conditionFailed, .rejected: "rejected"
      case .stale: "stale"
      case .membershipTimedOut, nil: nil
      }
    return RaftLogRecord(index: index, term: entry.term, operation: operation, result: result)
  }

  private func inspectedOutcome(of entry: LogEntry, at index: LogIndex) async throws -> StoreOutcome? {
    guard index <= instance.lastApplied, let request = entry.request, let id = UUID(uuidString: request.client)
    else { return nil }
    let receipt = try await storage.receipt(for: id)
    try Task.checkCancellation()
    guard let receipt, receipt.index == index else { return nil }
    return receipt.outcome
  }

  private static func inspectedJob(_ mutation: JobMutation) -> RaftLogRecord.Operation {
    switch mutation {
    case .enqueue(let job): return .job("enqueue \(job.id)", id: job.id, action: .enqueue)
    case .claim(let id, let worker, let attempts, _, _, _):
      return .job("claim \(id)", id: id, action: .claim(worker: worker, attempt: UInt64(attempts) + 1))
    case .renew(let id, let token, _, _, _, _): return .job("renew \(id)", id: id, action: .renew(token: token))
    case .finish(let id, let token, let proposed, _):
      let label =
        switch proposed {
        case .succeeded: "succeeded"
        case .retryable: "retryable"
        case .permanent: "permanent"
        case .leaseExpired: "lease expired"
        }
      return .job("finish \(id)", id: id, action: .finish(token: token, outcome: label))
    case .expire(let id, let token, _, _): return .job("expire \(id)", id: id, action: .expire(token: token))
    }
  }

  func inspectSnapshot(cursor: RaftSnapshotCursor?) async throws -> RaftSnapshotPage? {
    guard let (snapshot, file) = try await openInspectionSnapshot(at: cursor?.index) else { return nil }
    defer { try? await withTaskCancellationShield { try await file.close() } }
    return try await snapshot.page(from: file, cursor: cursor, limit: Self.inspectionPageSize)
  }

  private func openInspectionSnapshot(at index: LogIndex?) async throws -> (RaftSnapshotFile, ReadFileHandle)? {
    try await acquireRequestTransition()
    defer { releaseTransition() }
    try requireRunning()
    if let index, snapshot?.boundary.index != index { throw RaftServiceError.snapshotChanged }
    guard let snapshot else { return nil }
    return (snapshot, try await storage.openSnapshotHandle(snapshot.image))
  }

  private func submit(_ mutation: RaftMutation, id: UUID) async throws -> Plan {
    guard try mutation.encode().count <= ReplicationLimits.maximumPayloadBytes else {
      throw RaftServiceError.commandTooLarge
    }
    let prepared = try mutation.referenced()
    let command = try prepared.mutation.encode()
    if let receipt = try await storage.receipt(for: id) {
      return .complete(try Self.reply(id: id, command: command, receipt: receipt))
    }
    if membershipIntent(for: id) != nil { throw RaftServiceError.requestConflict }
    let identity = RequestIdentity(client: id.uuidString, requestId: 0)
    let pending = instance.log.first { $0.request == identity }
    if let pending, pending.command != command { throw RaftServiceError.requestConflict }
    guard instance.lastLogIndex < LogIndex.max - 1 else { throw RaftServiceError.invalidState }
    let entry = LogEntry(term: instance.currentTerm, command: command, request: identity, isNoOp: false)
    guard
      ReplicationLimits.entryBytes(entry)
        <= ReplicationLimits.availableEntryBytes(for: instance.peers.union([instance.id]))
    else { throw RaftServiceError.commandTooLarge }
    try RaftStorage.validate(prepared.mutation, entry: entry, at: instance.lastLogIndex + 1)
    if pending == nil, case .job(let job) = mutation {
      // A delayed proposal cannot revive a grant that expired since the leader sampled UTC.
      // Receipts and pending entries above still replay the original deterministic command.
      let expiry: Int64?
      switch job {
      case .claim(let jobID, _, let expectedAttempts, let observed, let expires, let deadline):
        guard !pendingClaims.values.contains(jobID),
          try await storage.isQueued(jobID, attempts: expectedAttempts, at: observed)
        else { return .complete(.store(.stale)) }
        expiry = min(expires, deadline)
      case .renew(_, _, _, let expires, _, _): expiry = expires
      case .finish(let id, let token, _, _): expiry = try await storage.leaseExpiry(for: id, token: token)
      case .enqueue, .expire: expiry = nil
      }
      try Task.checkCancellation()
      if let expiry, Self.nowMilliseconds >= expiry { return .complete(.store(.stale)) }
    }
    let actions = instance.receiveClientSubmit(
      identity.client, .init(requestId: identity.requestId, command: command, traceHeaders: [:]))
    let effects = try actions.compactMap { action -> TimerDirective? in
      switch action {
      case .persist: return .persist
      case .apply(let entry, let index): return .apply(entry: entry, atIndex: index)
      case .sendAppendEntry(let peer, let args): return .sendAppendEntry(to: peer, args: args)
      case .clientWriteAppended(let index, _, _):
        if case .job(.claim(let jobID, _, _, _, _, _)) = mutation { pendingClaims[index] = jobID }
        return nil
      case .sendClientSubmitReply: throw RaftServiceError.invalidState
      }
    }
    try await process(effects, bodies: prepared.bodies)
    return .write(id, command, instance.currentTerm)
  }

  private static func reply(id: UUID, command: Data, receipt: RaftReceipt) throws -> RaftReply {
    guard receipt.matches(command) else { throw RaftServiceError.requestConflict }
    if let outcome = receipt.outcome { return .store(outcome) }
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
    try await acquireRequestTransition()
    defer { releaseTransition() }
    try requireRunning()
    if let receipt = try await storage.receipt(for: id) {
      return try Self.reply(id: id, command: command, receipt: receipt)
    }
    if instance.role != .leader || term != instance.currentTerm { return .notLeader(instance.leaderId) }
    return nil
  }

  private func prepareRead(_ query: ReadQuery) async throws -> Plan {
    let membership = instance.membership
    if instance.committedMembership.hasQuorum([instance.id]), membership.hasQuorum([instance.id]) {
      return .complete(try await read(query))
    }
    // A committed entry in this term establishes the read index (Raft §8).
    // Only replies to RPCs sent after this point can confirm continued leadership.
    if instance.term(at: instance.commitIndex) == instance.currentTerm,
      !membership.isJoint, membership.operation?.pending != true,
      instance.membershipIndex <= instance.commitIndex
    {
      let round = ReadRound(afterRPC: nextRPC, membershipIndex: instance.membershipIndex)
      for peer in membership.voters where peer != instance.id {
        replicate(to: peer, request: instance.makeAppendEntries(for: peer).prefix(0))
      }
      return .read(query, instance.commitIndex, instance.currentTerm, round)
    }
    let effects = instance.proposeReadBarrier()
    guard !effects.isEmpty else { return .complete(.notLeader(nil)) }
    try await process(effects, bodies: [:])
    return .read(query, instance.lastLogIndex, instance.currentTerm, nil)
  }

  private func read(_ query: ReadQuery) async throws -> RaftReply {
    switch query {
    case .isMember(let id):
      let membership = try stableMembership()
      return .isMember(membership.members.contains(id.uuidString))
    case .blobReplicas(let sha256): return try await .blobReplicas(storage.blobReplicas(of: sha256))
    case .blobInventory(let nodeID, let cursor, let limit):
      return try await .blobInventory(
        storage.blobInventory(on: nodeID, after: cursor, limit: limit, identity: identity))
    case .value(let key): return .value(try await storage.value(for: key))
    case .values(let keys): return try await .values(storage.values(for: keys))
    case .scan(let range, let cursor, let limit):
      return try await .page(storage.scan(in: range, after: cursor, limit: limit, identity: identity))
    case .job(let id): return try await .job(storage.job(id), storage.attempts(for: id))
    case .jobSummary(let id): return try await .jobSummary(storage.job(id)?.summary)
    case .jobs(let queue, let after):
      let rows = try await storage.jobs(queue: queue, after: after, limit: 33)
      let page = Array(rows.prefix(32))
      return .jobs(page, next: page.count == rows.count ? nil : page.last?.submission.id)
    }
  }

  private func waitForRead(query: ReadQuery, index: LogIndex, term: Term, round: ReadRound?) async throws -> RaftReply {
    let deadline = ContinuousClock.now.advanced(by: .seconds(2))
    repeat {
      if let reply = try await readResult(query: query, index: index, term: term, round: round) { return reply }
      try await Task.sleep(for: .milliseconds(20))
    } while ContinuousClock.now < deadline
    return .notLeader(nil)
  }

  private func readResult(query: ReadQuery, index: LogIndex, term: Term, round: ReadRound?) async throws -> RaftReply? {
    try await acquireRequestTransition()
    defer { releaseTransition() }
    try requireRunning()
    guard instance.role == .leader, term == instance.currentTerm else { return .notLeader(instance.leaderId) }
    if let round {
      guard instance.membershipIndex == round.membershipIndex else { return .notLeader(nil) }
      guard instance.hasReadQuorum(after: round.afterRPC) else { return nil }
    }
    guard instance.lastApplied >= index else { return nil }
    return try await read(query)
  }

  private func membershipIntent(for id: UUID) -> MembershipIntent? {
    // After an election a leader may hold multiple surviving configurations beyond its local applied index.
    instance.log.lazy.compactMap { $0.membership?.operation?.intent }.first { $0.id == id }
  }

  private func stableMembership() throws -> ClusterMembership {
    let current = instance.membership
    guard !current.isJoint, current.operation?.pending != true, current == instance.committedMembership else {
      throw StoreMembershipError.changeInProgress
    }
    return current
  }

  private func prepareMembershipChange(_ change: MembershipChange, id: UUID) async throws -> Plan {
    let digest = change.digest(store: identity.storeID)
    if let receipt = try await storage.receipt(for: id) {
      return .complete(try Self.membershipReply(id: id, digest: digest, receipt: receipt))
    }
    if instance.log.contains(where: { $0.request == RequestIdentity(client: id.uuidString, requestId: 0) }) {
      throw RaftServiceError.requestConflict
    }
    if let intent = membershipIntent(for: id) {
      guard intent.digest == digest else { throw RaftServiceError.requestConflict }
      return .membership(id, digest, instance.currentTerm)
    }
    let current = try stableMembership()
    let target = try change.target(in: current)
    let intent = MembershipIntent(
      id: id, digest: digest, oldVoters: current.voters, targetVoters: target.voters,
      catchUpDeadline: Self.nowMilliseconds + 60_000)
    var proposed = instance
    let effects = try proposed.beginMembershipChange(intent, readers: target.readers)
    // Reserve room for the largest configuration before admission can become durable.
    guard let first = proposed.log.last?.membership else { throw RaftServiceError.invalidState }
    let joint = first.jointAfterCatchUp ?? first
    let available = ReplicationLimits.availableEntryBytes(for: joint.members.union([instance.id]))
    guard instance.log.dropFirst().allSatisfy({ ReplicationLimits.entryBytes($0) <= available })
    else { throw MembershipChangeError.invalidConfiguration }
    for configuration in [first, joint, joint.finalized].compactMap({ $0 }) {
      let entry = LogEntry(term: .max, membership: configuration)
      guard ReplicationLimits.supports(configuration), ReplicationLimits.entryBytes(entry) <= available
      else { throw MembershipChangeError.invalidConfiguration }
      try RaftStorage.validateLog(entry, index: .max)
    }
    instance = proposed
    try await process(effects, bodies: [:])
    return .membership(id, digest, instance.currentTerm)
  }

  private static func membershipReply(id: UUID, digest: Data, receipt: RaftReceipt) throws -> RaftReply {
    guard receipt.digest == digest else { throw RaftServiceError.requestConflict }
    if case .membershipTimedOut = receipt.outcome { return .membershipTimedOut(id) }
    return .applied(RaftWriteResult(requestID: id, index: receipt.index, removed: nil))
  }

  private func waitForMembership(id: UUID, digest: Data, term: Term) async throws -> RaftReply {
    let deadline = ContinuousClock.now + .seconds(2)
    repeat {
      do {
        try await acquireRequestTransition()
        defer { releaseTransition() }
        try requireRunning()
        if let receipt = try await storage.receipt(for: id) {
          return try Self.membershipReply(id: id, digest: digest, receipt: receipt)
        }
        guard instance.role == .leader, instance.currentTerm == term else { return .notLeader(instance.leaderId) }
      }
      try await Task.sleep(for: .milliseconds(20))
    } while ContinuousClock.now < deadline
    return .membershipPending
  }

  func vote(_ request: RequestVote.Args) async throws -> RequestVote.Reply {
    await acquireTransition()
    defer { releaseTransition() }
    try requireRunning()
    guard request.term < Term.max else { throw RaftServiceError.invalidState }
    advanceClock()
    let leadership = RaftDiagnostics.Leadership(instance)
    let previousVote = instance.votedFor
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
    recordRaftTransition(from: leadership, cause: "Vote request", peer: request.candidateId)
    if reply?.granted == true, previousVote != instance.votedFor || leadership.term != instance.currentTerm {
      diagnostics.record("Granted vote", term: instance.currentTerm, peer: request.candidateId)
    }
    try await process(effects, bodies: [:])
    guard let reply else { throw RaftServiceError.invalidState }
    return reply
  }

  func append(_ request: AppendEntries.Args, bodies: [Data]) async throws -> AppendEntries.Reply {
    // Keep processing heartbeats from the accepted leader during snapshot I/O when they can only reset the timer.
    let duringSnapshot =
      receivingSnapshot && request.term == instance.currentTerm
      && request.leaderId == instance.leaderId && request.entries.isEmpty
      && instance.lastApplied == instance.commitIndex
      && (min(request.leaderCommit, request.prevLogIndex) <= instance.commitIndex
        || instance.term(at: request.prevLogIndex) != request.prevLogTerm)
    if !duringSnapshot { try await acquireRequestTransition() }
    defer { if !duringSnapshot { releaseTransition() } }
    try requireRunning()
    guard request.term < Term.max, request.prevLogIndex < LogIndex.max - LogIndex(request.entries.count) else {
      throw RaftServiceError.invalidState
    }
    var missing: Set<ValueReference> = []
    var verified: ValueBodies = [:]
    if !request.entries.isEmpty, request.term >= instance.currentTerm,
      !instance.committedMembership.retiredVoters.contains(request.leaderId),
      instance.term(at: request.prevLogIndex) == request.prevLogTerm
    {
      let transfer = try BodyReplication(request)
      guard transfer.request.entries.count == request.entries.count else { throw RaftServiceError.invalidState }
      for bytes in bodies {
        let reference = ValueReference(bytes: bytes)
        guard transfer.references.contains(reference), verified[reference] == nil else {
          throw RaftServiceError.invalidState
        }
        _ = try JSONDecoder().decode(RaftValue.self, from: bytes)
        verified[reference] = bytes
      }
      let unverified = transfer.references.subtracting(verified.keys)
      let alreadyStored = request.entries.enumerated().allSatisfy { offset, entry in
        instance.entry(at: request.prevLogIndex + LogIndex(offset) + 1) == entry
      }
      if !alreadyStored, !unverified.isEmpty {
        // A backlog can need more disk seeks than fit in the initial AppendEntries RPC.
        // The existing body offer can supply all unchecked references within the transfer budget.
        missing =
          unverified.count > Self.maximumBodyLookupsPerAppend
          ? unverified : try await storage.missingBodies(in: unverified)
      }
    }
    try Task.checkCancellation()
    // An offer with missing bodies may advance the term and confirm the preceding prefix only.
    let accepted = missing.isEmpty ? request : request.prefix(0)
    advanceClock()
    let leadership = RaftDiagnostics.Leadership(instance)
    var reply: AppendEntries.Reply?
    var delay: Duration?
    let effects = instance.receiveAppendEntries(request.leaderId, accepted).compactMap { action -> TimerDirective? in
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
    let isHeartbeat = request.entries.isEmpty
    recordRaftTransition(
      from: leadership, cause: isHeartbeat ? "Heartbeat received" : "AppendEntries received", peer: request.leaderId)
    if duringSnapshot {
      precondition(effects.isEmpty)
    } else {
      try await process(effects, bodies: verified)
    }
    if let delay { reschedule(after: delay) }
    guard let reply else { throw RaftServiceError.invalidState }
    if isHeartbeat { diagnostics.inbound.record(reply) }
    if reply.success && !missing.isEmpty { throw MissingValueBodies(references: missing) }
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
      args.checksum.count == RaftSnapshotFile.checksumLength
    else { throw RaftServiceError.invalidState }
    await discardExpiredIncomingSnapshot(at: now())
    advanceClock()
    let leadership = RaftDiagnostics.Leadership(instance)
    guard instance.receiveInstallSnapshot(args) else { return snapshotReply(args, next: 0, installed: false) }
    recordRaftTransition(from: leadership, cause: "InstallSnapshot received", peer: args.leaderId)
    let delay = instance.getNextDelay()
    try await process(
      persisted.currentTerm == instance.currentTerm
        ? [.scheduleNext(delay: delay)] : [.persist, .scheduleNext(delay: delay)], bodies: [:])
    if args.lastIncludedIndex <= instance.commitIndex {
      let covered =
        args.lastIncludedIndex < instance.logBaseIndex
        || instance.term(at: args.lastIncludedIndex) == args.lastIncludedTerm
      return snapshotReply(args, next: covered ? args.totalLength : 0, installed: covered)
    }
    if let retryInstallAfter, now() < retryInstallAfter { throw RaftServiceError.insufficientSnapshotSpace }
    retryInstallAfter = nil
    receivingSnapshot = true
    defer { receivingSnapshot = false }
    do {
      return try await receiveSnapshotChunk(args, now: now)
    } catch  where RaftStorage.isSnapshotSpaceError(error) {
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
      received = try await storage.withSnapshotHandle(image) {
        try await RaftSnapshotFile.read(image, from: $0, version: RaftSnapshotFile.formatVersion)
      }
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
    stopJobScheduler()
    timer?.cancel()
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

  private func process(_ effects: [TimerDirective], bodies: ValueBodies) async throws {
    if instance.role != .leader { cancelReplication() }
    do {
      try await withTaskCancellationShield {
        for effect in effects {
          switch effect {
          case .persist:
            let state = instance.persistentState
            try await storage.persist(state, replacing: persisted, bodies: bodies, snapshot: nil, beforeCommit: nil)
            persisted = state
          case .apply(let entry, let index):
            let receipt = try await storage.apply(entry, at: index, beforeCommit: nil)
            pendingClaims[index] = nil
            if let membership = entry.membership {
              diagnostics.applied(membership, index: index, term: entry.term)
            }
            switch receipt?.outcome {
            case .accepted, .claimed: wakeJobWaiters()
            case .renewed(_, let expiry, _):
              // Most renewals only move expiry later. Wake the scheduler for an earlier stage deadline.
              if scheduledJobDeadline.map({ expiry < $0 }) ?? true { wakeJobWaiters() }
            default: break
            }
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
        if hasCompactedLog {
          do {
            hasCompactedLog = try await storage.reclaimCompactedLog()
          } catch  where RaftStorage.isSnapshotSpaceError(error) {
            // The published boundary is durable. Resume cleanup with the next event.
          }
        }
        try updateJobScheduler()
      }
    } catch {
      fail()
      throw error
    }
  }

  private func fail() {
    lifecycle = .failed
    stopJobScheduler()
    timer?.cancel()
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
    } catch  where RaftStorage.isSnapshotSpaceError(error) {
      retryCompactionAfter = ContinuousClock.now + Self.snapshotRetryDelay
    } catch {
      fail()
    }
  }

  private func publishSnapshot(_ update: RaftStorage.SnapshotUpdate, instance proposed: Instance) async throws {
    let state = proposed.persistentState
    do {
      try await storage.persist(
        state, replacing: persisted, bodies: [:], snapshot: update, beforeCommit: beforeSnapshotCommit)
    } catch  where RaftStorage.isSnapshotSpaceError(error) {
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
      diagnostics.record(
        "Installed snapshot #\(file.boundary.index)", term: instance.currentTerm, peer: instance.leaderId)
    }
    persisted = state
    snapshot = update.file
    hasCompactedLog = true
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
    let effects = timerEffects().map { effect in
      // While entries are in flight, probe only the preceding prefix on the heartbeat timer.
      if case .sendAppendEntry(let peer, let request) = effect, replication[.entries(peer)] != nil {
        return TimerDirective.sendAppendEntry(to: peer, args: request.prefix(0))
      }
      return effect
    }
    do {
      try await process(effects, bodies: [:])
      try await advanceMembershipChange()
    } catch {}
  }

  private func timerEffects() -> [TimerDirective] {
    let leadership = RaftDiagnostics.Leadership(instance)
    let previousBallot = leadership.role == .candidate ? RaftDiagnostics.ballot(instance) : nil
    let effects = instance.onTimerTick()
    if leadership.term != instance.currentTerm {
      let cause = previousBallot.map { "Election timed out (\($0)) · starting new election" } ?? "Started election"
      diagnostics.record(
        "\(cause) · term \(leadership.term) → \(instance.currentTerm)", term: instance.currentTerm, peer: nil)
      if instance.role == .leader { recordElectionWin() }
    } else {
      recordRaftTransition(from: leadership, cause: "Lost quorum contact", peer: nil)
    }
    return effects
  }

  private func recordRaftTransition(from previous: RaftDiagnostics.Leadership, cause: String, peer: PeerId?) {
    let next = RaftDiagnostics.Leadership(instance)
    let removed =
      previous.role == .leader && next.role != .leader && previous.term == next.term
      && !instance.committedMembership.voters.contains(instance.id)
    diagnostics.transition(from: previous, to: next, cause: removed ? "Removed from voters" : cause, peer: peer)
  }

  private func recordElectionWin() {
    diagnostics.record(
      "Elected leader · \(RaftDiagnostics.ballot(instance))", term: instance.currentTerm, peer: nil)
  }

  private func requestVote(from peer: PeerId, request: RequestVote.Args) {
    guard let transport else { return }
    let identity = self.identity
    Task { [weak self] in
      guard let reply = try? await transport.vote(peer: peer, identity: identity, request: request) else { return }
      await self?.voteFinished(peer: peer, request: request, reply: reply)
    }
  }

  private func voteFinished(peer: PeerId, request: RequestVote.Args, reply: RequestVote.Reply) async {
    await acquireTransition()
    defer { releaseTransition() }
    guard lifecycle == .running, reply.term < Term.max else { return }
    advanceClock()
    let leadership = RaftDiagnostics.Leadership(instance)
    let effects = instance.receiveRequestVoteReply(peer, request, reply).map { action -> TimerDirective in
      switch action {
      case .persist: .persist
      case .sendAppendEntry(let peer, let request): .sendAppendEntry(to: peer, args: request)
      case .scheduleNext(let delay): .scheduleNext(delay: delay)
      }
    }
    if leadership.role == .candidate, instance.role == .leader {
      recordElectionWin()
    } else {
      recordRaftTransition(from: leadership, cause: "Vote reply", peer: peer)
    }
    try? await process(effects, bodies: [:])
  }

  private func replicate(to peer: PeerId, request: AppendEntries.Args) {
    guard instance.role == .leader, let transport else { return }
    if snapshotTransfers[peer] == nil, instance.needsSnapshot(for: peer), let snapshot {
      sendSnapshot(snapshot, to: peer, transport: transport)
    }
    let slot = request.entries.isEmpty ? AppendSlot.heartbeat(peer) : .entries(peer)
    guard replication[slot] == nil else { return }
    nextRPC &+= 1
    let identity = self.identity
    let transfer: BodyReplication
    do { transfer = try BodyReplication(request.withRPCId(nextRPC, traceHeaders: [:])) } catch {
      fail()
      return
    }
    let args = transfer.request.arguments
    let task = Task { [weak self, storage] in
      let reply = try? await transport.append(peer: peer, identity: identity, transfer: transfer, storage: storage)
      await self?.appendFinished(peer: peer, slot: slot, request: args, reply: reply)
    }
    replication[slot] = (args.rpcId, task)
  }

  private func sendSnapshot(_ snapshot: RaftSnapshotFile, to peer: PeerId, transport: RaftTransport) {
    nextRPC &+= 1
    let identity = self.identity
    let args = InstallSnapshot.Args(
      term: instance.currentTerm, rpcId: nextRPC, leaderId: instance.id, lastIncludedIndex: snapshot.boundary.index,
      lastIncludedTerm: snapshot.boundary.term, offset: 0, totalLength: UInt64(snapshot.image.length),
      checksum: snapshot.image.checksum, data: Data())
    let task = Task { [weak self, storage] in
      let reply = try? await storage.withSnapshotHandle(snapshot.image) {
        try await transport.install(peer: peer, identity: identity, image: $0, request: args)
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

  private func appendFinished(
    peer: PeerId, slot: AppendSlot, request: AppendEntries.Args, reply: AppendEntries.Reply?
  ) async {
    await acquireTransition()
    defer { releaseTransition() }
    guard replication[slot]?.rpcID == request.rpcId else { return }
    replication.removeValue(forKey: slot)
    guard lifecycle == .running else { return }
    let isHeartbeat = request.entries.isEmpty
    if isHeartbeat { diagnostics.outbound.record(reply) }
    guard let reply, reply.term < Term.max else { return }
    advanceClock()
    let leadership = RaftDiagnostics.Leadership(instance)
    let actions = instance.receiveAppendEntriesReply(peer, request, reply)
    recordRaftTransition(from: leadership, cause: isHeartbeat ? "Heartbeat reply" : "AppendEntries reply", peer: peer)
    await replicationFinished(actions)
  }

  private func snapshotFinished(peer: PeerId, request: InstallSnapshot.Args, reply: InstallSnapshot.Reply?) async {
    await acquireTransition()
    defer { releaseTransition() }
    guard snapshotTransfers[peer]?.rpcID == request.rpcId else { return }
    snapshotTransfers.removeValue(forKey: peer)
    guard lifecycle == .running, let reply, reply.term < Term.max else { return }
    advanceClock()
    let leadership = RaftDiagnostics.Leadership(instance)
    let actions = instance.receiveInstallSnapshotReply(from: peer, sent: request, reply: reply)
    recordRaftTransition(from: leadership, cause: "InstallSnapshot reply", peer: peer)
    await replicationFinished(actions)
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
      try await process(effects, bodies: [:])
      try await advanceMembershipChange()
    } catch {}
  }

  private func advanceMembershipChange() async throws {
    var proposed = instance
    let effects = try proposed.advanceMembershipChange(observedAt: Self.nowMilliseconds)
    guard !effects.isEmpty else { return }
    guard let entry = proposed.log.last else { throw RaftServiceError.invalidState }
    try RaftStorage.validateLog(entry, index: proposed.lastLogIndex)
    instance = proposed
    try await process(effects, bodies: [:])
  }

  // Persist and apply a transition before the next event can observe it.
  private func acquireTransition() async {
    _ = await waitForTransition(cancellableWaiter: nil)
  }

  private func acquireRequestTransition() async throws {
    let id = UUID()
    let acquired = await withTaskCancellationHandler {
      await waitForTransition(cancellableWaiter: id)
    } onCancel: {
      Task { await self.cancelTransitionWaiter(id) }
    }
    guard acquired else { throw CancellationError() }
    // Cancellation can race with a grant. Pass ownership on before returning the error.
    if Task.isCancelled {
      releaseTransition()
      throw CancellationError()
    }
  }

  private func waitForTransition(cancellableWaiter id: UUID?) async -> Bool {
    if !inTransition {
      inTransition = true
      return true
    }
    return await withCheckedContinuation { waiter in
      if id != nil && Task.isCancelled {
        waiter.resume(returning: false)
      } else {
        transitionWaiters[id ?? UUID()] = waiter
      }
    }
  }

  private func cancelTransitionWaiter(_ id: UUID) {
    transitionWaiters.removeValue(forKey: id)?.resume(returning: false)
  }

  private func releaseTransition() {
    if transitionWaiters.isEmpty {
      inTransition = false
    } else {
      transitionWaiters.removeFirst().value.resume(returning: true)
    }
  }
}

extension RaftHost {
  private static var nowMilliseconds: Int64 {
    Int64((Date.now.timeIntervalSince1970 * 1_000).rounded(.down))
  }

  private func watchJobs() -> AsyncStream<Void> {
    let id = UUID()
    let (stream, continuation) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
    continuation.onTermination = { [weak self] _ in Task { await self?.removeJobWaiter(id) } }
    jobWaiters[id] = continuation
    return stream
  }

  private func removeJobWaiter(_ id: UUID) {
    jobWaiters.removeValue(forKey: id)
  }

  private func wakeJobWaiters() {
    for waiter in jobWaiters.values { waiter.finish() }
    jobWaiters.removeAll(keepingCapacity: true)
  }

  private static func waitForJobChange(_ changes: AsyncStream<Void>, until deadline: ContinuousClock.Instant?)
    async throws
  {
    try await withThrowingTaskGroup(of: Void.self) { tasks in
      tasks.addTask {
        var iterator = changes.makeAsyncIterator()
        _ = await iterator.next()
      }
      if let deadline {
        tasks.addTask { try await Task.sleep(until: deadline, clock: .continuous) }
      }
      defer { tasks.cancelAll() }
      _ = try await tasks.next()
    }
    try Task.checkCancellation()
  }

  private func updateJobScheduler() throws {
    let term = instance.role == .leader ? instance.currentTerm : nil
    guard term != schedulerTerm else { return }
    stopJobScheduler()
    guard let term else { return }
    // The ready index only reflects applied entries. Rebuild outstanding claims once when taking leadership.
    let unapplied = instance.log.suffix(Int(instance.lastLogIndex - instance.lastApplied))
    for (offset, entry) in unapplied.enumerated() where entry.request != nil {
      let command = try JSONDecoder().decode(LoggedMutation.self, from: entry.command)
      if case .job(.claim(let jobID, _, _, _, _, _)) = command {
        pendingClaims[instance.lastApplied + LogIndex(offset) + 1] = jobID
      }
    }
    schedulerTerm = term
    jobScheduler = Task { [weak self] in
      while !Task.isCancelled {
        do {
          guard let work = try await self?.scheduledJobs(term: term) else { return }
          for expiry in work.expirations {
            let proposal = RaftRequest.jobMutation(
              .expire(
                jobID: expiry.jobID, token: expiry.token, expectedRevision: expiry.revision, observedAt: work.observedAt
              ),
              requestID: UUID())
            // Keep the same proposal and receipt ID when a quorum is temporarily unavailable.
            while !Task.isCancelled {
              guard let reply = try await self?.execute(proposal) else { return }
              if case .store = reply { break }
              try await Task.sleep(for: .milliseconds(250))
            }
          }
          if work.expirations.isEmpty {
            try await Self.waitForJobChange(work.changes, until: work.deadline)
          }
        } catch is CancellationError {
          return
        } catch {
          do { try await Task.sleep(for: .seconds(1)) } catch { return }
        }
      }
    }
  }

  private func stopJobScheduler() {
    jobScheduler?.cancel()
    jobScheduler = nil
    schedulerTerm = nil
    pendingClaims.removeAll()
    scheduledJobDeadline = nil
    wakeJobWaiters()
  }

  private struct ScheduledJobs {
    let expirations: [JobExpiry]
    let observedAt: Int64
    let changes: AsyncStream<Void>
    let deadline: ContinuousClock.Instant?
  }

  private func scheduledJobs(term: Term) async throws -> ScheduledJobs? {
    await acquireTransition()
    defer { releaseTransition() }
    guard lifecycle == .running, schedulerTerm == term, !Task.isCancelled else { return nil }
    let now = Self.nowMilliseconds
    let instant = ContinuousClock.now
    let expirations = try await storage.expiringLeases(through: now, limit: 16)
    let ready = try await storage.nextReadyDeadline(after: now)
    let lease = try await storage.nextLeaseDeadline()
    scheduledJobDeadline = [ready, lease].compactMap { $0 }.min()
    let deadline = scheduledJobDeadline.map { milliseconds in
      instant + .milliseconds(min(max(milliseconds, now), now + 60_000) - now)
    }
    // A timer or a newly applied entry may have made previously delayed work eligible.
    wakeJobWaiters()
    return ScheduledJobs(expirations: expirations, observedAt: now, changes: watchJobs(), deadline: deadline)
  }
}
