import Foundation
import IndraRuntime
import Synchronization
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct DurableJobRuntimeTests {
  private enum Echo: JobDefinition {
    typealias Input = String
    typealias Output = String
    static let attemptPolicy: JobAttemptPolicy<NoJobStage> = .fixedTimeout(.seconds(300))
    static let name = "echo"
    static let version: UInt32 = 1
  }

  private enum EchoV2: JobDefinition {
    typealias Input = String
    typealias Output = String
    static let attemptPolicy: JobAttemptPolicy<NoJobStage> = .fixedTimeout(.seconds(300))
    static let name = "echo"
    static let version: UInt32 = 2
  }

  private enum Video: JobDefinition {
    enum Stage: UInt8, JobStage {
      case decode = 1
      case encode = 2
    }

    typealias Input = String
    typealias Output = String
    static let name = "video"
    static let version: UInt32 = 1
    static let attemptPolicy: JobAttemptPolicy<Stage> = .whileProgressing(
      startWithin: .seconds(2), stallAfter: [.decode: .seconds(3), .encode: .seconds(1)])
  }

  // Models a foreign async call that returns only when its own completion callback fires.
  private actor HandlerGate {
    private var waiter: CheckedContinuation<Void, Never>?
    private var released = false

    var isWaiting: Bool { waiter != nil }

    func wait() async {
      guard !released else { return }
      await withCheckedContinuation { waiter = $0 }
    }

    func release() {
      released = true
      waiter?.resume()
      waiter = nil
    }
  }

  private func observed(within duration: Duration, _ condition: () async throws -> Bool) async throws -> Bool {
    let deadline = ContinuousClock.now + duration
    while try await !condition() {
      if ContinuousClock.now >= deadline { return false }
      try await Task.sleep(for: .milliseconds(10))
    }
    return true
  }

  private var options: JobOptions {
    JobOptions(queue: "work", notBefore: .now, maximumAttempts: 2, initialRetryDelay: .zero, maximumRetryDelay: .zero)
  }

  private func submit<Job: JobDefinition>(
    _ id: JobID<Job>, input: Job.Input, options: JobOptions, requestID: UUID, to state: any StateClient
  ) async throws {
    var batch = StateBatch()
    try batch.enqueue(id, input: input, options: options)
    try await state.commit(batch, requestID: requestID)
  }

  private func pinnedTransport(for context: ServiceContext) throws -> RaftTransport {
    let transport = RaftTransport(
      receptionist: context.receptionist, system: context.actorSystem, cluster: context.cluster,
      storeID: context.storeID.uuidString)
    try transport.pin(
      RaftIdentity(
        cluster: context.cluster, storeID: context.storeID.uuidString, bootstrapNode: context.nodeID.uuidString))
    return transport
  }

  @Test func aForwardingDeadlinePreservesTheLastAttemptWhenTheLeaderReturns() async throws {
    try await withNode { _, context in
      let transport = try pinnedTransport(for: context)
      let jobs = try await context.jobs
      let job = JobID<Echo>(UUID())
      let options = JobOptions(
        queue: "work", notBefore: .now, maximumAttempts: 1, initialRetryDelay: .zero, maximumRetryDelay: .zero)
      try await submit(job, input: "ready", options: options, requestID: UUID(), to: context.state)
      let capability = JobCapability(queue: options.queue, name: Echo.name, version: Echo.version)
      let prepare = RaftForward(
        peer: nil, group: transport.configuredStore, request: .prepareClaim(capability, workerID: UUID()))
      guard case .candidate(let claim?) = try await transport.forward(prepare, until: nil) else {
        Issue.record("Expected the leader to prepare the first attempt")
        return
      }
      let service = try #require(try await context.receptionist.lookup(RaftService.key).first)
      await context.receptionist.unregister(service, from: RaftService.key)
      let deadline = ContinuousClock.now + .milliseconds(150)
      let restore = Task {
        try await Task.sleep(until: deadline + .milliseconds(150))
        try await context.receptionist.register(service, with: RaftService.key)
      }
      defer { restore.cancel() }
      let submit = RaftForward(
        peer: nil, group: transport.configuredStore, request: .jobMutation(claim, requestID: UUID()))
      await #expect(throws: RaftServiceError.noLeader) { try await transport.forward(submit, until: deadline) }
      try await restore.value
      guard case .queued(_, attempts: 0) = try await jobs.status(job) else {
        Issue.record("Forwarding consumed the job's only attempt after the worker deadline")
        return
      }
      try await jobs.register(Echo.self, queue: options.queue, maxConcurrent: 1) { text, _ in text }
      try #require(
        try await observed(within: .seconds(3)) {
          if case .succeeded("ready", attempts: 1) = try await jobs.status(job) { return true }
          return false
        })
    }
  }

  @Test func workerDeadlineBoundsAnInFlightClaimPoll() async throws {
    try await withNode { _, context in
      let transport = try pinnedTransport(for: context)
      let capability = JobCapability(queue: "empty", name: Echo.name, version: Echo.version)
      let prepare = RaftForward(
        peer: nil, group: transport.configuredStore, request: .prepareClaim(capability, workerID: UUID()))
      let deadline = ContinuousClock.now + .milliseconds(100)
      await #expect(throws: RaftServiceError.noLeader) {
        // An empty queue can wake early when the scheduler starts.
        repeat {
          guard case .candidate(nil) = try await transport.forward(prepare, until: deadline) else { return }
        } while ContinuousClock.now < deadline
      }
      #expect(ContinuousClock.now < deadline + .milliseconds(700))
    }
  }

  @Test func slowerClockSamplePreservesTheLastConfirmedLease() {
    let start = ContinuousClock.now
    let previous = start + .seconds(15)
    let attemptDeadline = start + .seconds(16)
    var confirmed = previous
    // The request started at 5s. The leader sampled its clock at 6.25s and extended the store lease to 16s.
    let estimate = (start + .seconds(5)) + .milliseconds(9_750)
    let accepted = StoreClient.confirmRenewal(
      deadline: &confirmed, estimate: estimate, attemptDeadline: attemptDeadline,
      acknowledgedAt: start + .milliseconds(6_500))
    #expect(accepted)
    #expect(confirmed == previous)
  }

  @Test func renewalHonorsTheAttemptLimitAndCannotReviveAnExpiredLease() {
    let start = ContinuousClock.now
    let previous = start + .seconds(15)
    let attemptDeadline = start + .seconds(16)
    let estimate = start + .seconds(18)
    var expired = previous
    let late = StoreClient.confirmRenewal(
      deadline: &expired, estimate: estimate, attemptDeadline: attemptDeadline, acknowledgedAt: previous)
    #expect(!late)
    #expect(expired == previous)
    var active = previous
    let timely = StoreClient.confirmRenewal(
      deadline: &active, estimate: estimate, attemptDeadline: attemptDeadline, acknowledgedAt: start + .seconds(10))
    #expect(timely)
    #expect(active == attemptDeadline)
  }

  @Test func advancingReportsKeepAnAttemptAliveThroughShorterStageWindows() async throws {
    try await withNode { _, context in
      let jobs = try await context.jobs
      let id = JobID<Video>(UUID())
      let captured = Mutex<JobContext<Video>?>(nil)
      let finish = Mutex(false)
      defer { finish.withLock { $0 = true } }
      try await jobs.register(Video.self, queue: "work", maxConcurrent: 1) { text, invocation in
        captured.withLock { $0 = invocation }
        try invocation.report(stage: .decode, completed: 100)
        let transition = ContinuousClock.now + .seconds(2)
        try await Task.sleep(until: transition)
        var frame: UInt64 = 0
        while !finish.withLock({ $0 }) {
          try invocation.report(stage: .encode, completed: frame)
          try invocation.report(stage: .decode, completed: .max)
          frame += 1
          try await Task.sleep(for: .milliseconds(75))
        }
        return text
      }
      try await submit(id, input: "done", options: options, requestID: UUID(), to: context.state)
      try #require(
        try await observed(within: .seconds(4)) {
          guard case .running(1, _, let progress?) = try await jobs.status(id) else { return false }
          return progress.stage == .decode && progress.completed == 100
        })
      var first: JobProgress<Video.Stage>?
      try #require(
        try await observed(within: .seconds(5)) {
          guard case .running(1, let expiry, let progress?) = try await jobs.status(id), progress.stage == .encode
          else { return false }
          #expect(abs(expiry.timeIntervalSince(progress.lastAdvancedAt) - 1) < 0.001)
          guard let initial = first else {
            first = progress
            return false
          }
          return progress.lastAdvancedAt.timeIntervalSince(initial.lastAdvancedAt) >= 1
            && progress.completed > initial.completed
        })
      finish.withLock { $0 = true }
      try #require(
        try await observed(within: .seconds(3)) {
          if case .succeeded("done", attempts: 1) = try await jobs.status(id) { return true }
          return false
        })
      let ended = try #require(captured.withLock { $0 })
      #expect(throws: CancellationError.self) { try ended.report(stage: .encode, completed: .max) }
    }
  }

  @Test func lateProgressWakesTheWorkerBeforeStartupAndStageExpiry() async throws {
    try await withNode { _, context in
      let jobs = try await context.jobs
      let id = JobID<Video>(UUID())
      let captured = Mutex<JobContext<Video>?>(nil)
      let (release, gate) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingOldest(0))
      defer { gate.finish() }
      try await jobs.register(Video.self, queue: "work", maxConcurrent: 1) { text, invocation in
        captured.withLock { $0 = invocation }
        var iterator = release.makeAsyncIterator()
        _ = await iterator.next()
        return text
      }
      try await submit(id, input: "done", options: options, requestID: UUID(), to: context.state)
      try #require(try await observed(within: .seconds(3)) { captured.withLock { $0 != nil } })
      let invocation = try #require(captured.withLock { $0 })
      guard case .running(1, let initialExpiry, nil) = try await jobs.status(id) else {
        Issue.record("Expected a live first attempt waiting for its first progress report")
        return
      }
      // The 2s startup policy normally polls at 0.67s and 1.33s; report in the last interval.
      try await Task.sleep(for: .seconds(initialExpiry.timeIntervalSinceNow - 0.45))
      try invocation.report(stage: .decode, completed: 1)
      var stageExpiry: Date?
      try #require(
        try await observed(within: .seconds(1)) {
          guard case .running(1, let expiry, let progress?) = try await jobs.status(id),
            progress.completed == 1
          else { return false }
          stageExpiry = expiry
          return true
        })
      // With a 3s stall policy the last regular poll is at 2s. Advance within the same stage after it.
      let expiry = try #require(stageExpiry)
      try await Task.sleep(for: .seconds(expiry.timeIntervalSinceNow - 0.6))
      try invocation.report(stage: .decode, completed: 2)
      try #require(
        try await observed(within: .seconds(1)) {
          guard case .running(1, let extended, let progress?) = try await jobs.status(id)
          else { return false }
          return progress.completed == 2 && extended > expiry
        })
      gate.finish()
      try #require(
        try await observed(within: .seconds(3)) {
          if case .succeeded("done", attempts: 1) = try await jobs.status(id) { return true }
          return false
        })
    }
  }

  @Test func repeatedReportsFromALiveHandlerExpireAndFenceItsContext() async throws {
    try await withNode { _, context in
      let jobs = try await context.jobs
      let id = JobID<Video>(UUID())
      let captured = Mutex<JobContext<Video>?>(nil)
      let cancelled = Mutex(false)
      try await jobs.register(Video.self, queue: "work", maxConcurrent: 1) { text, invocation in
        if invocation.attempt == 2 { return text }
        captured.withLock { $0 = invocation }
        return try await withTaskCancellationHandler {
          while true {
            // The child stays alive even if its last report races the watchdog.
            try? invocation.report(stage: .encode, completed: 10)
            try? invocation.report(stage: .encode, completed: 9)
            try await Task.sleep(for: .milliseconds(25))
          }
        } onCancel: {
          cancelled.withLock { $0 = true }
        }
      }
      try await submit(id, input: "retried", options: options, requestID: UUID(), to: context.state)
      var initial: JobProgress<Video.Stage>?
      try #require(
        try await observed(within: .seconds(4)) {
          guard case .running(1, _, let progress?) = try await jobs.status(id) else { return false }
          initial = progress
          return true
        })
      let first = try #require(initial)
      #expect(first.completed == 10)
      try await Task.sleep(for: .milliseconds(400))
      guard case .running(1, _, let repeated?) = try await jobs.status(id) else {
        Issue.record("Expected the first attempt to remain live within the one-second stall timeout")
        return
      }
      #expect(repeated == first)
      try #require(
        try await observed(within: .seconds(4)) {
          if case .succeeded("retried", attempts: 2) = try await jobs.status(id) { return true }
          return false
        })
      #expect(cancelled.withLock { $0 })
      let stale = try #require(captured.withLock { $0 })
      #expect(throws: CancellationError.self) { try stale.report(stage: .encode, completed: 11) }
    }
  }

  @Test func shutdownCompletesWhileAHandlerIgnoresCancellation() async throws {
    try await withNode { runtime, context in
      let gate = HandlerGate()
      defer { await gate.release() }
      let jobs = try await context.jobs
      let cancelled = Mutex(false)
      try await jobs.register(Echo.self, queue: "work", maxConcurrent: 1) { text, _ in
        await withTaskCancellationHandler {
          await gate.wait()
        } onCancel: {
          cancelled.withLock { $0 = true }
        }
        return text
      }
      try await submit(JobID<Echo>(UUID()), input: "blocked", options: options, requestID: UUID(), to: context.state)
      try #require(try await observed(within: .seconds(3)) { await gate.isWaiting })
      let stopped = Mutex(false)
      let shutdown = Task {
        await runtime.shutdown()
        stopped.withLock { $0 = true }
      }
      #expect(try await observed(within: .seconds(3)) { stopped.withLock { $0 } })
      #expect(try await observed(within: .seconds(3)) { cancelled.withLock { $0 } })
      #expect(await gate.isWaiting)
      await gate.release()
      await shutdown.value
    }
  }

  @Test func lostLeaseFencesTheHandlerWithoutOversubscribingItsSlot() async throws {
    try await withNode { _, context in
      let gate = HandlerGate()
      defer { await gate.release() }
      let jobs = try await context.jobs
      let cancelled = Mutex(false)
      let first = JobID<Echo>(UUID())
      let next = JobID<Echo>(UUID())
      try await jobs.register(Echo.self, queue: "work", maxConcurrent: 1) { text, invocation in
        if invocation.jobID == first.rawValue {
          await withTaskCancellationHandler {
            await gate.wait()
          } onCancel: {
            cancelled.withLock { $0 = true }
          }
        }
        return text
      }
      let state = try await context.state
      try await submit(first, input: "late", options: options, requestID: UUID(), to: state)
      try #require(try await observed(within: .seconds(3)) { await gate.isWaiting })
      try await submit(next, input: "next", options: options, requestID: UUID(), to: state)
      let transport = try pinnedTransport(for: context)
      func send(_ request: RaftRequest) async throws -> RaftReply {
        try await transport.forward(
          RaftForward(peer: nil, group: transport.configuredStore, request: request), until: nil)
      }
      guard case .job(let job?, _) = try await send(.jobStatus(first.rawValue)), case .running(let lease) = job.state
      else {
        Issue.record("Expected a running job")
        return
      }

      let expiry = JobMutation.expire(
        jobID: first.rawValue, token: lease.token, expectedRevision: lease.revision, observedAt: lease.expiresAt)
      try #require(try await send(.jobMutation(expiry, requestID: UUID())) == .store(.accepted))
      let takeover = JobMutation.claim(
        jobID: first.rawValue, workerID: UUID(), expectedAttempts: job.attempts, observedAt: lease.expiresAt,
        expiresAt: lease.expiresAt + 1_000, attemptDeadline: lease.expiresAt + 2_000)
      guard case .store(.claimed(let replacement)) = try await send(.jobMutation(takeover, requestID: UUID())) else {
        Issue.record("Expected another worker to acquire the expired job")
        return
      }
      let finish = JobMutation.finish(
        jobID: first.rawValue, token: replacement.token,
        outcome: .succeeded(output: try JSONEncoder().encode("replacement")), observedAt: lease.expiresAt)
      try #require(try await send(.jobMutation(finish, requestID: UUID())) == .store(.accepted))
      try #require(try await observed(within: .seconds(10)) { cancelled.withLock { $0 } })
      #expect(await gate.isWaiting)
      #expect(
        try await !observed(within: .milliseconds(200)) {
          if case .queued(_, 0) = try await jobs.status(next) { return false }
          return true
        })
      await gate.release()
      try #require(
        try await observed(within: .seconds(3)) {
          if case .succeeded("next", attempts: 1) = try await jobs.status(next) { return true }
          return false
        })
      guard case .succeeded("replacement", attempts: 2) = try await jobs.status(first) else {
        Issue.record("The late result replaced the new attempt's output")
        return
      }
    }
  }

  @Test(arguments: [false, true])
  func isolatedHandlerIsCancelledAtLastConfirmedExpiry(afterRenewal: Bool) async throws {
    try await withNode { _, context in
      let jobs = try await context.jobs
      let id = JobID<Echo>(UUID())
      let cancelled = Mutex<ContinuousClock.Instant?>(nil)
      let (gate, release) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
      defer { release.finish() }
      try await jobs.register(Echo.self, queue: "work", maxConcurrent: 1) { text, _ in
        var wait = gate.makeAsyncIterator()
        _ = await wait.next()
        if Task.isCancelled { cancelled.withLock { $0 = .now } }
        return text
      }
      try await submit(id, input: "isolated", options: options, requestID: UUID(), to: context.state)
      var original: Date?
      var latest: Date?
      try #require(
        try await observed(within: .seconds(10)) {
          guard case .running(1, let expiry, _) = try await jobs.status(id) else { return false }
          if original == nil { original = expiry }
          latest = expiry
          return !afterRenewal || original != expiry
        })
      // Remove the worker's route to the leader while the scheduler and handler are still running.
      let service = try #require(try await context.receptionist.lookup(RaftService.key).first)
      await context.receptionist.unregister(service, from: RaftService.key)
      let expiry = try #require(latest)
      let deadline = ContinuousClock.now + .seconds(expiry.timeIntervalSinceNow)
      try #require(
        try await observed(within: ContinuousClock.now.duration(to: deadline) + .seconds(2)) {
          cancelled.withLock { $0 != nil }
        })
      let stopped = try #require(cancelled.withLock { $0 })
      #expect(stopped >= deadline - .seconds(1))
      #expect(stopped <= deadline + .seconds(2))
    }
  }

  private func withNode(_ run: @Sendable (NodeRuntime, ServiceContext) async throws -> Void) async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let system = try await TCPActorSystem(
        host: "127.0.0.1", advertisedHost: "127.0.0.1", port: 0,
        callTimeout: .seconds(4), connectTimeout: .seconds(1))
      let configuration = NodeConfiguration(
        id: UUID(), name: "worker", cluster: "jobs", storeID: UUID(),
        services: .init(
          replicaHosting: .replica(directory: root.string, startup: .bootstrap), blobDirectory: nil, setuDirectory: nil),
        controlSocket: root.appending("control.sock").string, listenHost: "127.0.0.1",
        advertisedHost: "127.0.0.1", port: 0, seeds: [], probeIntervalMilliseconds: 200, requestTimeoutMilliseconds: 500
      )
      let runtime = NodeRuntime(
        configuration: configuration, configurationPath: root.appending("config").string, peerHistoryPath: nil,
        system: system)
      defer { await runtime.shutdown() }
      let installed = Mutex<ServiceContext?>(nil)
      try await runtime.start(services: [StoreService.install, { context in installed.withLock { $0 = context } }])
      try await run(runtime, #require(installed.withLock { $0 }))
    }
  }

  @Test func conditionalDocumentUpdateMovesIndexEntryAtomically() async throws {
    try await withNode { _, context in
      let state = try await context.state
      let recordKey = "records/id/1"
      let firstIndex = "records/by-group/a/1"
      let nextIndex = "records/by-group/b/1"
      let competingIndex = "records/by-group/c/1"
      let original = StateValue.document([
        "group": .string("a"), "label": .string("Café"), "revision": .uint64(1)
      ])
      let updated = StateValue.document([
        "group": .string("b"), "label": .string("Updated"), "revision": .uint64(2)
      ])
      var create = StateBatch()
      create.require(recordKey, equals: nil)
      create.put(recordKey, value: original)
      create.put(firstIndex, value: .string(recordKey))
      try await state.commit(create, requestID: UUID())
      #expect(
        try await state.values(for: [recordKey, firstIndex]) == [recordKey: original, firstIndex: .string(recordKey)])

      var edit = StateBatch()
      // A second client may encode the same text with a decomposed accent.
      edit.require(
        recordKey,
        equals: .document([
          "revision": .uint64(1), "label": .string("Cafe\u{301}"), "group": .string("a")
        ]))
      edit.put(recordKey, value: updated)
      edit.delete(firstIndex)
      edit.put(nextIndex, value: .string(recordKey))
      let editID = UUID()
      try await state.commit(edit, requestID: editID)
      try await state.commit(edit, requestID: editID)

      var competing = StateBatch()
      competing.require(recordKey, equals: original)
      competing.put(recordKey, value: .document(["group": .string("c"), "revision": .uint64(2)]))
      competing.delete(firstIndex)
      competing.put(competingIndex, value: .string(recordKey))
      await #expect(throws: StateWriteError.conditionFailed) {
        try await state.commit(competing, requestID: UUID())
      }
      #expect(try await state.value(for: recordKey) == updated)
      #expect(
        try await state.values(for: [recordKey, firstIndex, nextIndex, competingIndex])
          == [recordKey: updated, nextIndex: .string(recordKey)])
      let page = try await state.scan(in: "records/"..<"records0", after: nil, limit: 10)
      #expect(
        page.entries == [
          StateEntry(key: nextIndex, value: .string(recordKey)), StateEntry(key: recordKey, value: updated)
        ])
      #expect(page.nextCursor == nil)
    }
  }

  @Test func largeStateBatchAndConsistentPagesThroughTheClient() async throws {
    try await withNode { _, context in
      let state = try await context.state
      let body = String(repeating: "\u{0000}", count: 65_536)
      var batch = StateBatch()
      batch.require("b", equals: nil)
      for key in ["a", "b", "c", "d", "e"] { batch.put(key, value: .string(key == "b" ? body : key)) }
      let id = UUID()
      try await state.commit(batch, requestID: id)
      let range = "b"..<"e"
      let first = try await state.scan(in: range, after: nil, limit: 2)
      #expect(first.entries.map(\.key) == ["b", "c"])
      #expect(first.entries.first?.value == .string(body))
      let cursor = try #require(first.nextCursor)
      try await state.commit(batch, requestID: id)
      let second = try await state.scan(in: range, after: cursor, limit: 2)
      #expect(second.entries.map(\.key) == ["d"])
      #expect(second.nextCursor == nil)
      #expect(try await state.values(for: ["b", "absent", "b", "d"]) == ["b": .string(body), "d": .string("d")])
      await #expect(throws: StateReadError.invalidCursor) {
        try await state.scan(in: "c"..<"z", after: cursor, limit: 2)
      }
      var edit = StateBatch()
      edit.require("b", equals: .string(body))
      edit.put("b", value: .string("edited"))
      edit.delete("c")
      try await state.commit(edit, requestID: UUID())
      await #expect(throws: StateReadError.snapshotChanged) {
        try await state.scan(in: range, after: cursor, limit: 2)
      }
      #expect(try await state.values(for: ["b", "c"]) == ["b": .string("edited")])

      for key in ["large/1", "large/2", "large/3"] {
        var write = StateBatch()
        write.put(key, value: .string(body))
        try await state.commit(write, requestID: UUID())
      }
      let all = "large/"..<"large0"
      let page = try await state.scan(in: all, after: nil, limit: 100)
      #expect(page.entries.map(\.key) == ["large/1", "large/2"])
      let next = try #require(page.nextCursor)
      let remaining = try await state.scan(in: all, after: next, limit: 100)
      #expect(remaining.entries.map(\.key) == ["large/3"])
      #expect(remaining.nextCursor == nil)
      await #expect(throws: StateReadError.batchTooLarge) {
        try await state.values(for: ["large/1", "large/2", "large/3"])
      }
    }
  }

  @Test(.timeLimit(.minutes(1)))
  func typedWorkerRunsCommittedJobsAndHonorsDefinitionAndConcurrency() async throws {
    try await withNode { _, context in
      let jobs = try await context.jobs
      let state = try await context.state
      let active = Mutex((current: 0, maximum: 0, earliest: Date.distantFuture))
      let (release, gate) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
      defer { gate.finish() }
      try await jobs.register(Echo.self, queue: "work", maxConcurrent: 2) { text, context in
        active.withLock {
          $0.current += 1
          $0.maximum = max($0.maximum, $0.current)
          $0.earliest = min($0.earliest, .now)
        }
        defer { active.withLock { $0.current -= 1 } }
        let concurrentDeadline = ContinuousClock.now + .seconds(5)
        while active.withLock({ $0.maximum }) < 2 {
          try #require(ContinuousClock.now < concurrentDeadline)
          try await Task.sleep(for: .milliseconds(10))
        }
        if text == "exhaust" || context.attempt == 1 && text == "retry" { throw JobFailure.retryable(code: "busy") }
        if text == "oversized" { return String(repeating: text, count: 1_024) }
        if text == "renew" {
          var iterator = release.makeAsyncIterator()
          _ = await iterator.next()
        }
        return text.uppercased()
      }
      #expect(
        await context.receptionist.services().contains { $0.registration.key == "indra.jobs.worker.work.echo.v1" })
      let options = JobOptions(
        queue: "work", notBefore: .now.addingTimeInterval(0.15), maximumAttempts: 2,
        initialRetryDelay: .milliseconds(30), maximumRetryDelay: .milliseconds(90))
      let first = JobID<Echo>(UUID())
      let exhausted = JobID<Echo>(UUID())
      let otherVersion = JobID<EchoV2>(UUID())
      let texts = ["alpha", "beta", "gamma", "delta"]
      let ids = texts.map { _ in JobID<Echo>(UUID()) }
      var batch = StateBatch()
      batch.require("inserted", equals: nil)
      batch.put("inserted", value: .string("yes"))
      try batch.enqueue(first, input: "retry", options: options)
      try batch.enqueue(exhausted, input: "exhaust", options: options)
      try batch.enqueue(otherVersion, input: "unused", options: options)
      let requestID = UUID()
      try await state.commit(batch, requestID: requestID)
      try await state.commit(batch, requestID: requestID)
      #expect(try await state.value(for: "inserted") == .string("yes"))
      for (id, text) in zip(ids, texts) {
        try await submit(id, input: text, options: options, requestID: UUID(), to: state)
      }
      let oversized = JobID<Echo>(UUID())
      try await submit(oversized, input: "oversized", options: options, requestID: UUID(), to: state)

      let deadline = ContinuousClock.now + .seconds(8)
      for (id, expected) in zip(ids + [first], texts + ["retry"]) {
        while true {
          if case .succeeded(let output, let attempts) = try await jobs.status(id) {
            #expect(output == expected.uppercased())
            #expect(attempts == (expected == "retry" ? 2 : 1))
            break
          }
          try #require(ContinuousClock.now < deadline)
          try await Task.sleep(for: .milliseconds(25))
        }
      }
      for (id, expected, count) in [(exhausted, "busy", UInt32(2)), (oversized, "result-too-large", 1)] {
        while true {
          if case .failed(let code, let attempts) = try await jobs.status(id) {
            #expect(code == expected)
            #expect(attempts == count)
            break
          }
          try #require(ContinuousClock.now < deadline)
          try await Task.sleep(for: .milliseconds(25))
        }
      }
      guard case .queued(_, let attempts) = try await jobs.status(otherVersion) else {
        Issue.record("A version 1 worker claimed a version 2 job")
        return
      }
      #expect(attempts == 0)
      #expect(active.withLock { $0.maximum } == 2)
      #expect(active.withLock { $0.earliest } >= options.notBefore)

      let longJob = JobID<Echo>(UUID())
      try await submit(longJob, input: "renew", options: options, requestID: UUID(), to: state)
      var firstExpiry: Date?
      let renewalDeadline = ContinuousClock.now + .seconds(12)
      while true {
        if case .running(let attempt, let expires, _) = try await jobs.status(longJob) {
          #expect(attempt == 1)
          if let firstExpiry, expires > firstExpiry { break }
          firstExpiry = expires
        }
        try #require(ContinuousClock.now < renewalDeadline)
        try await Task.sleep(for: .milliseconds(100))
      }
      gate.finish()
      while true {
        if case .succeeded(let output, let attempts) = try await jobs.status(longJob) {
          #expect(output == "RENEW")
          #expect(attempts == 1)
          break
        }
        try #require(ContinuousClock.now < renewalDeadline)
        try await Task.sleep(for: .milliseconds(25))
      }
    }
  }
}
