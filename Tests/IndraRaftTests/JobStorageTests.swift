import Foundation
import IndraRuntime
import NIOCore
import RaftCore
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct JobStorageTests {
  private static func job(id: UUID, name: String, notBefore: Int64, attempts: UInt32) -> JobSubmission {
    JobSubmission(
      id: id, queue: "render", name: name, version: 1, input: Data([0, 1]), notBefore: notBefore,
      maximumAttempts: attempts, initialRetryDelayMilliseconds: 10, maximumRetryDelayMilliseconds: 15)
  }

  @Test func logInspectionReportsTheAppliedResultOfEachJobProposal() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let job = Self.job(id: UUID(), name: "image", notBefore: 0, attempts: 2)
      let batch = StoreBatch(conditions: [], writes: [.put(key: "order", value: .string("accepted"))], jobs: [job])
      _ = try await host.execute(.commitBatch(batch, requestID: UUID()))
      _ = try await host.execute(.commitBatch(batch, requestID: UUID()))
      let worker = UUID()
      let capability = JobCapability(queue: job.queue, name: job.name, version: job.version)
      guard case .candidate(let claim?) = try await host.execute(.prepareClaim(capability, workerID: worker)),
        case .store(.claimed(let grant)) = try await host.execute(.jobMutation(claim, requestID: UUID()))
      else { throw RaftServiceError.invalidState }
      _ = try await host.execute(.jobMutation(claim, requestID: UUID()))
      _ = try await host.execute(
        .jobMutation(
          .finish(
            jobID: job.id, token: grant.token, outcome: .succeeded(output: Data([1, 2])),
            observedAt: grant.expiresAt - 1),
          requestID: UUID()))
      let entries = try await host.inspectLog(before: nil).entries.prefix(5)
      let batchOperation = RaftLogRecord.Operation.batch(writes: 1, jobs: 1, jobIDs: [job.id])
      let claimOperation = RaftLogRecord.Operation.job(
        "claim \(job.id)", id: job.id, action: .claim(worker: worker, attempt: 1))
      #expect(
        entries.map(\.operation) == [
          .job("finish \(job.id)", id: job.id, action: .finish(token: grant.token, outcome: "succeeded")),
          claimOperation, claimOperation, batchOperation, batchOperation
        ])
      #expect(entries.map(\.result) == ["accepted", "stale", "claimed", "rejected", "accepted"])
    }
  }

  @Test func olderAndNewerMonitorsCanDecodeBatchAndJobRecords() throws {
    struct PreviousRecord: Codable, Equatable {
      enum Operation: Codable, Equatable {
        case batch(writes: Int, jobs: Int)
        case job(String)
      }
      let index: UInt64
      let term: UInt64
      let operation: Operation
    }
    let id = UUID()
    let summary = "renew \(id)"
    let pairs: [(PreviousRecord.Operation, RaftLogRecord.Operation, RaftLogRecord.Operation)] = [
      (.batch(writes: 2, jobs: 1), .batch(writes: 2, jobs: 1, jobIDs: [id]), .batch(writes: 2, jobs: 1, jobIDs: nil)),
      (.job(summary), .job(summary, id: id, action: .renew(token: 3)), .job(summary, id: nil, action: nil))
    ]
    let encoder = JSONEncoder()
    let decoder = JSONDecoder()
    for (previous, detailed, fallback) in pairs {
      let old = PreviousRecord(index: 12, term: 2, operation: previous)
      let new = RaftLogRecord(index: 12, term: 2, operation: detailed, result: "accepted")
      #expect(try decoder.decode(PreviousRecord.self, from: encoder.encode(new)) == old)
      #expect(
        try decoder.decode(RaftLogRecord.self, from: encoder.encode(old))
          == RaftLogRecord(index: 12, term: 2, operation: fallback, result: nil))
    }
  }

  @Test func batchConditionsAndEnqueueShareTheDurableReceipt() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let job = Self.job(id: UUID(), name: "image", notBefore: 10, attempts: 3)
      let batch = StoreBatch(
        conditions: [.init(key: "ticket", equals: nil)],
        writes: [.put(key: "ticket", value: .string("submitted"))], jobs: [job])
      let requestID = UUID()
      let request = RaftRequest.commitBatch(batch, requestID: requestID)
      #expect(try await host.execute(request) == .store(.accepted))
      await host.stop()

      let recovered = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await recovered.stop() }
      #expect(try await recovered.execute(request) == .store(.accepted))
      let queued = StoredJob(submission: job, attempts: 0, state: .queued(eligibleAt: 10))
      #expect(try await recovered.execute(.jobStatus(job.id)) == .job(queued, []))
      #expect(try await recovered.execute(.get(key: "ticket")) == .value(.string("submitted")))

      let other = Self.job(id: UUID(), name: "image", notBefore: 5, attempts: 1)
      let failed = StoreBatch(
        conditions: batch.conditions,
        writes: [.delete(key: "ticket")], jobs: [other])
      let failedID = UUID()
      #expect(
        try await recovered.execute(.commitBatch(failed, requestID: failedID))
          == .store(.rejected("State condition failed")))
      #expect(try await recovered.execute(.get(key: "ticket")) == .value(.string("submitted")))
      #expect(try await recovered.execute(.jobStatus(other.id)) == .job(nil, []))
      let duplicate = StoreBatch(conditions: [], writes: [.delete(key: "ticket")], jobs: [other, job])
      #expect(
        try await recovered.execute(.commitBatch(duplicate, requestID: UUID()))
          == .store(.rejected("Job ID already exists")))
      #expect(try await recovered.execute(.get(key: "ticket")) == .value(.string("submitted")))
      #expect(try await recovered.execute(.jobStatus(other.id)) == .job(nil, []))
      await #expect(throws: RaftServiceError.requestConflict) {
        try await recovered.execute(.commitBatch(failed, requestID: requestID))
      }
      _ = try await recovered.execute(.delete(key: "ticket", requestID: UUID()))
      #expect(
        try await recovered.execute(.commitBatch(failed, requestID: failedID))
          == .store(.rejected("State condition failed")))
    }
  }

  @Test(arguments: [false, true])
  func onlyTheFirstCommittedCompletionClosesTheLease(expiryWins: Bool) async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      // Simulate recorded leader times beyond the live scheduler's wall clock.
      let start: Int64 = 4_102_444_800_000
      let job = Self.job(id: UUID(), name: "image", notBefore: start, attempts: 3)
      let worker = UUID()
      func apply(_ mutation: JobMutation) async throws -> StoreOutcome {
        guard case .store(let outcome) = try await host.execute(.jobMutation(mutation, requestID: UUID()))
        else { throw RaftServiceError.invalidState }
        return outcome
      }
      #expect(try await apply(.enqueue(job)) == .accepted)
      #expect(
        try await apply(
          .claim(
            jobID: job.id, workerID: worker, expectedAttempts: 0, observedAt: start - 1, expiresAt: start + 10,
            attemptDeadline: start + 20))
          == .stale)
      let mutation = JobMutation.claim(
        jobID: job.id, workerID: worker, expectedAttempts: 0, observedAt: start, expiresAt: start + 10,
        attemptDeadline: start + 20)
      let claimed = ClaimedJob(
        jobID: job.id, input: job.input, attempt: 1, token: 1, expiresAt: start + 10, attemptDeadline: start + 20)
      #expect(try await apply(mutation) == .claimed(claimed))
      #expect(try await apply(mutation) == .stale)
      #expect(try await apply(.renew(jobID: job.id, token: 1, expiresAt: start + 40)) == .accepted)
      #expect(try await apply(.expire(jobID: job.id, token: 1, expectedRevision: 1, observedAt: start + 21)) == .stale)
      #expect(try await apply(.expire(jobID: job.id, token: 1, expectedRevision: 2, observedAt: start + 19)) == .stale)
      let finish = JobMutation.finish(
        jobID: job.id, token: 1, outcome: .succeeded(output: Data([7])), observedAt: start + 22)
      let expire = JobMutation.expire(jobID: job.id, token: 1, expectedRevision: 2, observedAt: start + 20)
      #expect(try await apply(expiryWins ? expire : finish) == .accepted)
      #expect(try await apply(expiryWins ? finish : expire) == .stale)
      if expiryWins {
        #expect(
          try await apply(
            .claim(
              jobID: job.id, workerID: worker, expectedAttempts: 1, observedAt: start + 29, expiresAt: start + 31,
              attemptDeadline: start + 32))
            == .stale)
        guard
          case .claimed(let claim) = try await apply(
            .claim(
              jobID: job.id, workerID: worker, expectedAttempts: 1, observedAt: start + 30, expiresAt: start + 31,
              attemptDeadline: start + 32))
        else { throw RaftServiceError.invalidState }
        #expect(claim.attempt == 2)
        #expect(try await apply(finish) == .stale)
        #expect(
          try await apply(
            .finish(jobID: job.id, token: claim.token, outcome: .retryable(code: "flaky"), observedAt: start + 28))
            == .accepted
        )
        guard case .job(let stored, _) = try await host.execute(.jobStatus(job.id)) else {
          throw RaftServiceError.invalidState
        }
        // A newly elected leader can have an earlier UTC clock than the leader that issued the lease.
        #expect(stored?.state == .queued(eligibleAt: start + 43))
        _ = try await apply(
          .claim(
            jobID: job.id, workerID: worker, expectedAttempts: 2, observedAt: start + 46, expiresAt: start + 50,
            attemptDeadline: start + 51)
        )
        #expect(
          try await apply(.finish(jobID: job.id, token: 3, outcome: .retryable(code: "limit"), observedAt: start + 48))
            == .accepted)
      }
      guard case .job(let stored, let history) = try await host.execute(.jobStatus(job.id)) else {
        throw RaftServiceError.invalidState
      }
      #expect(stored?.state == (expiryWins ? .failed("limit") : .succeeded(Data([7]))))
      #expect(history.first?.outcome == (expiryWins ? .leaseExpired : .succeeded(output: Data([7]))))
      #expect(history.count == (expiryWins ? 3 : 1))
    }
  }

  @Test func expiredClaimLeavesTheLastAttemptAvailable() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let job = Self.job(id: UUID(), name: "image", notBefore: 0, attempts: 1)
      #expect(try await host.execute(.jobMutation(.enqueue(job), requestID: UUID())) == .store(.accepted))
      let before = try await host.inspectLog(before: nil)
      guard case .jobTime(let now) = try await host.execute(.jobTime) else { throw RaftServiceError.invalidState }
      let worker = UUID()
      let expired = JobMutation.claim(
        jobID: job.id, workerID: worker, expectedAttempts: 0, observedAt: now - 15_000, expiresAt: now,
        attemptDeadline: now + 60_000)
      #expect(try await host.execute(.jobMutation(expired, requestID: UUID())) == .store(.stale))
      #expect(try await host.inspectLog(before: nil) == before)
      #expect(
        try await host.execute(.jobStatus(job.id))
          == .job(
            StoredJob(submission: job, attempts: 0, state: .queued(eligibleAt: 0)), []))

      let capability = JobCapability(queue: job.queue, name: job.name, version: job.version)
      guard case .candidate(let fresh?) = try await host.execute(.prepareClaim(capability, workerID: worker)),
        case .store(.claimed(let grant)) = try await host.execute(.jobMutation(fresh, requestID: UUID()))
      else { throw RaftServiceError.invalidState }
      #expect(grant.attempt == 1)
    }
  }

  @Test func expiredCommittedClaimReplaysItsOriginalGrantAfterRecovery() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let job = Self.job(id: UUID(), name: "image", notBefore: 0, attempts: 1)
      #expect(try await host.execute(.jobMutation(.enqueue(job), requestID: UUID())) == .store(.accepted))
      await host.stop()

      let claim = JobMutation.claim(
        jobID: job.id, workerID: UUID(), expectedAttempts: 0, observedAt: 10, expiresAt: 20, attemptDeadline: 30)
      let requestID = UUID()
      try await Self.commitWithoutApplying(RaftMutation.job(claim).encode(), requestID: requestID, in: path)
      let recovered = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await recovered.stop() }
      let original = ClaimedJob(
        jobID: job.id, input: job.input, attempt: 1, token: 1, expiresAt: 20, attemptDeadline: 30)
      #expect(try await recovered.execute(.jobMutation(claim, requestID: requestID)) == .store(.claimed(original)))
      let changed = JobMutation.claim(
        jobID: job.id, workerID: UUID(), expectedAttempts: 0, observedAt: 10, expiresAt: 20, attemptDeadline: 30)
      await #expect(throws: RaftServiceError.requestConflict) {
        try await recovered.execute(.jobMutation(changed, requestID: requestID))
      }
    }
  }

  @Test func competingClaimsCannotCrossAnImmediateRetry() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let job = JobSubmission(
        id: UUID(), queue: "render", name: "image", version: 1, input: Data(), notBefore: 0, maximumAttempts: 2,
        initialRetryDelayMilliseconds: 0, maximumRetryDelayMilliseconds: 0)
      #expect(try await host.execute(.jobMutation(.enqueue(job), requestID: UUID())) == .store(.accepted))
      let capability = JobCapability(queue: job.queue, name: job.name, version: job.version)
      func prepare(worker: UUID) async throws -> JobMutation {
        guard case .candidate(let claim?) = try await host.execute(.prepareClaim(capability, workerID: worker)) else {
          throw RaftServiceError.invalidState
        }
        return claim
      }

      let worker = UUID()
      let first = try await prepare(worker: UUID())
      let second = try await prepare(worker: worker)
      guard case .claim(_, _, 0, let observed, let expiry, let deadline) = second,
        case .store(.claimed(let grant)) = try await host.execute(.jobMutation(first, requestID: UUID()))
      else { throw RaftServiceError.invalidState }
      let retry = JobMutation.finish(
        jobID: job.id, token: grant.token, outcome: .retryable(code: "retry"), observedAt: observed)
      #expect(try await host.execute(.jobMutation(retry, requestID: UUID())) == .store(.accepted))
      let queued = try await host.execute(.jobStatus(job.id))
      guard case .job(let stored?, _) = queued else { throw RaftServiceError.invalidState }
      #expect(stored.state == .queued(eligibleAt: observed))
      #expect(stored.attempts == 1)

      let staleID = UUID()
      let stale = RaftRequest.jobMutation(second, requestID: staleID)
      #expect(try await host.execute(stale) == .store(.stale))
      #expect(try await host.execute(.jobStatus(job.id)) == queued)
      let changed = JobMutation.claim(
        jobID: job.id, workerID: worker, expectedAttempts: 1, observedAt: observed, expiresAt: expiry,
        attemptDeadline: deadline)
      await #expect(throws: RaftServiceError.requestConflict) {
        try await host.execute(.jobMutation(changed, requestID: staleID))
      }
      let fresh = try await prepare(worker: worker)
      guard case .store(.claimed(let next)) = try await host.execute(.jobMutation(fresh, requestID: UUID())) else {
        throw RaftServiceError.invalidState
      }
      #expect(next.attempt == 2)
      #expect(try await host.execute(stale) == .store(.stale))
    }
  }

  @Test func recoveryAppliesLegacyClaimsAndNewSubmissionsRequireTheAttemptCount() async throws {
    enum LegacyJobMutation: Decodable {
      case claim(jobID: UUID, workerID: UUID, observedAt: Int64, expiresAt: Int64, attemptDeadline: Int64)
    }
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let job = Self.job(id: UUID(), name: "image", notBefore: 0, attempts: 2)
      #expect(try await host.execute(.jobMutation(.enqueue(job), requestID: UUID())) == .store(.accepted))
      let worker = UUID()
      let command = Data(
        (#"{"job":{"_0":{"claim":{"attemptDeadline":4102444800020,"expiresAt":4102444800010,"#
          + #""jobID":"\#(job.id)","observedAt":4102444800000,"workerID":"\#(worker)"}}}}"#).utf8)
      let legacy = try JSONDecoder().decode(RaftMutation.self, from: command)
      #expect(try legacy.encode() == command)
      guard case .job(let claim) = legacy, case .legacyClaim = claim else { throw RaftServiceError.invalidState }
      let current = JobMutation.claim(
        jobID: job.id, workerID: worker, expectedAttempts: 0, observedAt: 0, expiresAt: 10, attemptDeadline: 20)
      let decoder = JSONDecoder()
      _ = try decoder.decode(LegacyJobMutation.self, from: JSONEncoder().encode(claim))
      let currentBytes = try JSONEncoder().encode(current)
      #expect(throws: DecodingError.self) { try decoder.decode(LegacyJobMutation.self, from: currentBytes) }
      #expect(try decoder.decode(JobMutation.self, from: currentBytes) == current)
      let requestID = UUID()
      let request = RaftRequest.jobMutation(claim, requestID: requestID)
      await #expect(throws: IndraError.self) { try await host.execute(request) }
      await host.stop()

      try await Self.commitWithoutApplying(command, requestID: requestID, in: path)

      let recovered = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await recovered.stop() }
      guard case .store(.claimed(let grant)) = try await recovered.execute(request),
        case .job(let stored?, let history) = try await recovered.execute(.jobStatus(job.id))
      else { throw RaftServiceError.invalidState }
      #expect(grant.attempt == 1)
      #expect(stored.attempts == 1)
      #expect(history.map(\.workerID) == [worker])
    }
  }

  private static func commitWithoutApplying(_ command: Data, requestID: UUID, in path: FilePath) async throws {
    let storage = try await RaftStorage.open(in: path, node: "leader", cluster: "test", storeID: "store")
    defer { try? await storage.close() }
    let (state, applied, _) = try await storage.load()
    try #require(state.commitIndex == 1 && applied == 1)
    let entry = LogEntry(
      term: state.currentTerm, command: command, request: RequestIdentity(client: requestID.uuidString, requestId: 0),
      isNoOp: false)
    let committed = PersistentState(
      currentTerm: state.currentTerm, votedFor: state.votedFor, log: state.log + [entry], commitIndex: applied + 1,
      logBaseIndex: state.logBaseIndex, snapshot: state.snapshot, initialMembership: state.initialMembership)
    try await storage.persist(committed, replacing: state, snapshot: nil, beforeCommit: nil)
  }

  @Test func reclaimsKeepABoundedHistoryAndFenceTheOldestToken() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      let start: Int64 = 4_102_444_800_000
      let attempts = RaftStorage.retainedAttempts + 1
      let job = Self.job(id: UUID(), name: "image", notBefore: start, attempts: attempts)
      let worker = UUID()
      _ = try await host.execute(.jobMutation(.enqueue(job), requestID: UUID()))
      for number in 1...attempts {
        let observed = start + Int64(number) * 100
        let claim = JobMutation.claim(
          jobID: job.id, workerID: worker, expectedAttempts: number - 1, observedAt: observed,
          expiresAt: observed + 5, attemptDeadline: observed + 10)
        guard case .store(.claimed(let grant)) = try await host.execute(.jobMutation(claim, requestID: UUID()))
        else { throw RaftServiceError.invalidState }
        #expect(grant.token == UInt64(number))
        let expire = JobMutation.expire(
          jobID: job.id, token: grant.token, expectedRevision: 1, observedAt: observed + 5)
        #expect(try await host.execute(.jobMutation(expire, requestID: UUID())) == .store(.accepted))
      }
      guard case .job(let stored, let history) = try await host.execute(.jobStatus(job.id))
      else { throw RaftServiceError.invalidState }
      #expect(history.map(\.number) == Array(2...attempts))
      #expect(stored?.state == .failed("leaseExpired"))
      #expect(stored?.attempts == attempts)
      let stale = JobMutation.finish(jobID: job.id, token: 1, outcome: .succeeded(output: Data()), observedAt: .max)
      #expect(try await host.execute(.jobMutation(stale, requestID: UUID())) == .store(.stale))
    }
  }

  @Test func snapshotInstallationRebuildsDeadlinesAndRetryReceipts() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let path = root.appending("replica")
      try await FileSystem.shared.createDirectory(
        at: path, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let host = try await RaftHost.open(
        in: root, node: "leader", cluster: "test", storeID: "store", mode: .bootstrap, beforeSnapshotCommit: nil)
      defer { await host.stop() }
      // Simulate recorded leader times beyond the live scheduler's wall clock.
      let start: Int64 = 4_102_444_800_000
      let running = Self.job(id: UUID(), name: "convert", notBefore: start - 1, attempts: 3)
      let delayed = Self.job(id: UUID(), name: "upload", notBefore: start + 75, attempts: 1)
      let batchID = UUID()
      #expect(
        try await host.execute(
          .commitBatch(
            .init(conditions: [], writes: [], jobs: [running, delayed]),
            requestID: batchID)) == .store(.accepted))
      let claimID = UUID()
      let claim = JobMutation.claim(
        jobID: running.id, workerID: UUID(), expectedAttempts: 0, observedAt: start + 1, expiresAt: start + 10,
        attemptDeadline: start + 15)
      _ = try await host.execute(.jobMutation(claim, requestID: claimID))
      _ = try await host.execute(
        .jobMutation(.renew(jobID: running.id, token: 1, expiresAt: start + 12), requestID: UUID()))
      await host.stop()
      let leader = try await RaftStorage.open(in: root, node: "leader", cluster: "test", storeID: "store")
      defer { try? await leader.close() }
      let (state, applied, _) = try await leader.load()
      let membership = try #require(state.initialMembership)
      let boundary = RaftSnapshotFile.Boundary(index: applied, term: state.currentTerm, membership: membership)
      let snapshot = try await leader.makeSnapshot(boundary: boundary, onPinned: {})
      let follower = try await RaftStorage.open(in: path, node: "follower", cluster: "test", storeID: "store")
      defer { try? await follower.close() }
      let empty = try await follower.load().state
      var draft = try await follower.createSnapshotDraft()
      let bytes = try await leader.withSnapshotHandle(snapshot.image) {
        try await $0.readChunk(fromAbsoluteOffset: 0, length: .bytes(snapshot.image.length))
      }
      try await draft.append(bytes)
      try await follower.sealSnapshotDraft(draft)
      let image = draft.image()
      let incoming = try await follower.withSnapshotHandle(image) { try await RaftSnapshotFile.read(image, from: $0) }
      let installed = PersistentState(
        currentTerm: state.currentTerm, votedFor: nil, log: [.init(term: state.currentTerm, membership: membership)],
        commitIndex: applied, logBaseIndex: applied, snapshot: boundary.consensusSnapshot, initialMembership: membership
      )
      try await follower.persist(installed, replacing: empty, snapshot: .install(incoming), beforeCommit: nil)
      try await follower.close()

      let replica = try await RaftStorage.open(in: path, node: "follower", cluster: "test", storeID: "store")
      defer { try? await replica.close() }
      #expect(try await replica.load().applied == applied)
      #expect(try await replica.receipt(for: batchID)?.outcome == .accepted)
      let original = try await leader.receipt(for: claimID)?.outcome
      #expect(try await replica.receipt(for: claimID)?.outcome == original)
      #expect(try await replica.nextReady(queue: delayed.queue, name: delayed.name, version: 1)?.submission == delayed)
      #expect(try await replica.nextReady(queue: delayed.queue, name: delayed.name, version: 2) == nil)
      #expect(try await replica.nextReadyDeadline(after: start + 74) == start + 75)
      #expect(try await replica.nextReadyDeadline(after: start + 75) == nil)
      #expect(try await replica.nextLeaseDeadline() == start + 12)
      #expect(try await replica.expiringLeases(through: start + 11, limit: 10).isEmpty)
      #expect(
        try await replica.expiringLeases(through: start + 12, limit: 10) == [
          .init(jobID: running.id, token: 1, revision: 2, expiresAt: start + 12)
        ])
      #expect(try await replica.attempts(for: running.id).map(\.number) == [1])

      let next = RaftSnapshotFile.Boundary(index: applied + 1, term: state.currentTerm, membership: membership)
      let invalidDraft = try await replica.createSnapshotDraft()
      var writer = RaftSnapshotFile.Writer(draft: invalidDraft)
      try await writer.write(next)
      try await writer.write(JobSnapshotRow(partition: .jobLease, key: running.id.uuidString, row: .id(running.id)))
      let invalidImage = try await writer.finish(values: 0, receipts: 0)
      try await replica.sealSnapshotDraft(invalidDraft)
      let invalidFile = try await replica.withSnapshotHandle(invalidImage) {
        try await RaftSnapshotFile.read(invalidImage, from: $0)
      }
      let proposed = PersistentState(
        currentTerm: state.currentTerm, votedFor: nil, log: [.init(term: state.currentTerm, membership: membership)],
        commitIndex: next.index, logBaseIndex: next.index, snapshot: next.consensusSnapshot,
        initialMembership: membership)
      await #expect(throws: RaftServiceError.invalidState) {
        try await replica.persist(proposed, replacing: installed, snapshot: .install(invalidFile), beforeCommit: nil)
      }
      #expect(try await replica.nextLeaseDeadline() == start + 12)
      #expect(try await replica.receipt(for: batchID)?.outcome == .accepted)
    }
  }
}
