import BTree
import Distributed
import Foundation
import IndraRuntime
import RaftCore
import Synchronization
import TCPActorSystem

struct JobCapability: Codable, Hashable, Sendable {
  let queue: String
  let name: String
  let version: UInt32
}

struct WorkerDefinition: Codable, Sendable {
  let storeID: String
  let capability: JobCapability
  let maxConcurrent: Int
}

distributed actor JobWorkerService {
  static let serviceName = "indra.jobs.worker"
  typealias ActorSystem = TCPActorSystem
  let definition: WorkerDefinition

  init(actorSystem: ActorSystem, definition: WorkerDefinition) {
    self.actorSystem = actorSystem
    self.definition = definition
  }

  distributed func describe() -> WorkerDefinition { definition }
}

actor StoreClient: NodeStoreClient {
  static let leaseMilliseconds: Int64 = 15_000

  private struct LocalAttempt: Sendable {
    var deadline: ContinuousClock.Instant
    var progress: JobProgressValue?
    var reporting = true
    var sleeper: Task<Void, Never>?
    var progressWaiter: AsyncStream<Void>.Continuation?

    mutating func shorten(to limit: ContinuousClock.Instant) {
      if limit < deadline {
        deadline = limit
        sleeper?.cancel()
      }
    }
  }

  private enum Route: Sendable {
    case embedded(RaftTransport, Receptionist, TCPActorSystem)
    case socket(SocketRoute)
  }

  private let route: Route
  private let workerID: UUID
  private var registrations: [JobCapability: Int] = [:]
  private var workers: [Task<Void, Never>] = []
  private var stopped = false

  private init(context: ServiceContext, transport: RaftTransport) {
    self.route = .embedded(transport, context.receptionist, context.actorSystem)
    self.workerID = context.nodeID
  }

  init(route: SocketRoute) {
    self.route = .socket(route)
    self.workerID = route.identity.nodeID
  }

  static func install(in context: ServiceContext, transport: RaftTransport) async throws -> StoreClient {
    try await SocketRoute.install(in: context, transport: transport)
    let client = StoreClient(context: context, transport: transport)
    try await context.onShutdown { await client.stop() }
    try await context.installStoreClient(client)
    return client
  }

  var hasJobHandlers: Bool { !stopped && !workers.isEmpty }

  func stop() async {
    stopped = true
    for worker in workers { worker.cancel() }
    for worker in workers { await worker.value }
    workers.removeAll()
    registrations.removeAll()
  }

  func checkActive() throws {
    try Task.checkCancellation()
    guard !stopped else { throw RaftServiceError.stopped }
  }

  private func request(_ request: RaftRequest, until deadline: ContinuousClock.Instant?) async throws -> RaftReply {
    try checkActive()
    switch route {
    case .embedded(let transport, _, _):
      return try await transport.forward(
        RaftForward(peer: nil, group: transport.configuredStore, request: request), until: deadline)
    case .socket(let route):
      return try await route.request(request, until: deadline)
    }
  }

  func value(for key: String) async throws -> StateValue? {
    guard case .value(let value) = try await request(.get(key: key), until: nil) else {
      throw RaftServiceError.invalidState
    }
    return value
  }

  func record(_ blob: BlobRef, on nodeID: UUID, targetCopies: Int) async throws {
    switch try await request(
      .recordBlob(blob, nodeID: nodeID, targetCopies: targetCopies, requestID: UUID()), until: nil)
    {
    case .store(.accepted): return
    case .store(.rejected(let reason)): throw IndraError(reason)
    default: throw RaftServiceError.invalidState
    }
  }

  func replicas(of sha256: String) async throws -> BlobReplicas? {
    guard case .blobReplicas(let replicas) = try await request(.blobReplicas(sha256), until: nil) else {
      throw RaftServiceError.invalidState
    }
    return replicas
  }

  func inventory(on nodeID: UUID, after cursor: StateCursor?, limit: Int) async throws -> BlobInventoryPage {
    guard
      case .blobInventory(let page) = try await request(.blobInventory(nodeID, after: cursor, limit: limit), until: nil)
    else { throw RaftServiceError.invalidState }
    return page
  }

  func values(for keys: [String]) async throws -> [String: StateValue] {
    guard case .values(let values) = try await request(.values(keys), until: nil) else {
      throw RaftServiceError.invalidState
    }
    return values
  }

  func scan(in range: Range<String>, after cursor: StateCursor?, limit: Int) async throws -> StatePage {
    guard case .page(let page) = try await request(.scan(range, after: cursor, limit: limit), until: nil) else {
      throw RaftServiceError.invalidState
    }
    return page
  }

  func commit(_ batch: StateBatch, requestID: UUID) async throws {
    let wire = StoreBatch(
      conditions: batch.conditions.map { StoreCondition(key: $0.key, equals: $0.equals) },
      writes: batch.writes.map {
        switch $0 {
        case .put(let key, let value): .put(key: key, value: value)
        case .delete(let key): .delete(key: key)
        }
      }, jobs: batch.jobs)
    let reply: RaftReply
    do {
      reply = try await request(.commitBatch(wire, requestID: requestID), until: nil)
    } catch RaftServiceError.requestConflict {
      throw StateWriteError.requestConflict
    }
    switch reply {
    case .store(.accepted): return
    case .store(.conditionFailed): throw StateWriteError.conditionFailed
    case .store(.rejected(let code)): throw IndraError(code)
    default: throw RaftServiceError.invalidState
    }
  }

  func status<Job: JobDefinition>(_ id: JobID<Job>) async throws -> JobStatus<Job>? {
    guard case .jobSummary(let job) = try await request(.jobSummary(id.rawValue), until: nil) else {
      throw RaftServiceError.invalidState
    }
    guard let job else { return nil }
    guard job.name == Job.name, job.version == Job.version else {
      throw IndraError("The job ID belongs to another definition or version")
    }
    switch job.state {
    case .queued(let eligibleAt):
      return .queued(eligibleAt: Self.date(eligibleAt), attempts: job.attempts)
    case .running(let lease):
      let progress: JobProgress<Job.Stage>? = try lease.progress.map { saved in
        guard let stage = Job.Stage(rawValue: saved.value.stage) else {
          throw IndraError("The job reported an unknown stage for this definition")
        }
        return JobProgress(
          stage: stage, completed: saved.value.completed, lastAdvancedAt: Self.date(saved.lastAdvancedAt))
      }
      return .running(attempt: job.attempts, leaseExpiresAt: Self.date(lease.expiresAt), progress: progress)
    case .succeeded(let output):
      return try .succeeded(JSONDecoder().decode(Job.Output.self, from: output), attempts: job.attempts)
    case .failed(let code):
      return .failed(code: code, attempts: job.attempts)
    }
  }

  private static func date(_ milliseconds: Int64) -> Date {
    Date(timeIntervalSince1970: Double(milliseconds) / 1_000)
  }

  func register<Job: JobDefinition>(
    _ job: Job.Type, queue: String, maxConcurrent: Int,
    handler: @escaping @Sendable (Job.Input, JobContext<Job>) async throws -> Job.Output
  ) async throws {
    _ = try StoredJobAttemptPolicy(Job.attemptPolicy)
    guard !stopped, (1...128).contains(queue.utf8.count), (1...128).contains(Job.name.utf8.count), maxConcurrent > 0,
      maxConcurrent <= StoreService.maximumWorkerSlots - registrations.values.reduce(0, +)
    else { throw IndraError("Invalid worker definition, queue or concurrency limit") }
    let capability = JobCapability(queue: queue, name: Job.name, version: Job.version)
    guard registrations[capability] == nil else { throw IndraError("Job handler is already registered") }
    registrations[capability] = maxConcurrent
    do {
      switch route {
      case .embedded(let transport, let receptionist, let system):
        let definition = WorkerDefinition(
          storeID: transport.storeID, capability: capability, maxConcurrent: maxConcurrent)
        let withdraw = try await definition.publish(system: system, receptionist: receptionist)
        guard !stopped else {
          await withdraw()
          throw RaftServiceError.stopped
        }
      case .socket(let route):
        let advertisement = try await route.advertise(capability, maxConcurrent: maxConcurrent)
        guard !stopped else {
          advertisement.cancel()
          await advertisement.value
          throw RaftServiceError.stopped
        }
        workers.append(advertisement)
      }
    } catch {
      registrations[capability] = nil
      throw error
    }
    for _ in 0..<maxConcurrent {
      workers.append(
        Task {
          await runWorker(capability: capability) { (input: Data, context: JobContext<Job>) in
            guard let decoded = try? JSONDecoder().decode(Job.Input.self, from: input) else {
              return .permanent(code: "invalid-input")
            }
            do {
              let output = try await handler(decoded, context)
              let encoder = JSONEncoder()
              encoder.outputFormatting = [.sortedKeys]
              do { return try .succeeded(output: encoder.encode(output)) } catch {
                return .permanent(code: "invalid-output")
              }
            } catch JobFailure.retryable(let code) {
              return .retryable(code: code)
            } catch JobFailure.permanent(let code) {
              return .permanent(code: code)
            } catch {
              return .retryable(code: "handler-error")
            }
          }
        })
    }
  }

  private func workerRequest(_ payload: RaftRequest, until deadline: ContinuousClock.Instant?) async throws -> RaftReply
  {
    while true {
      if let deadline, ContinuousClock.now >= deadline { throw RaftServiceError.noLeader }
      do { return try await request(payload, until: deadline) } catch RaftServiceError.noLeader {
        let retry = ContinuousClock.now + .milliseconds(250)
        try await Task.sleep(until: min(retry, deadline ?? retry))
      }
    }
  }

  private func mutate(
    _ mutation: JobMutation, requestID: UUID, until deadline: ContinuousClock.Instant?
  ) async throws -> StoreOutcome {
    guard
      case .store(let outcome) = try await workerRequest(.jobMutation(mutation, requestID: requestID), until: deadline)
    else {
      throw RaftServiceError.invalidState
    }
    return outcome
  }

  private func leaderTime(until deadline: ContinuousClock.Instant?) async throws -> Int64 {
    guard case .jobTime(let now) = try await workerRequest(.jobTime, until: deadline) else {
      throw RaftServiceError.invalidState
    }
    return now
  }

  private func runWorker<Job: JobDefinition>(
    capability: JobCapability, handler: @escaping @Sendable (Data, JobContext<Job>) async -> AttemptOutcome
  ) async {
    while !Task.isCancelled {
      do {
        let started = ContinuousClock.now
        let leaseDeadline = started + .milliseconds(Self.leaseMilliseconds)
        guard
          case .candidate(let candidate?) = try await request(
            .prepareClaim(capability, workerID: workerID), until: leaseDeadline)
        else { continue }
        guard case .claim(_, _, _, let observedAt, let expiresAt, _) = candidate else {
          throw RaftServiceError.invalidState
        }
        let confirmed = started + .milliseconds(expiresAt - observedAt)
        guard ContinuousClock.now < confirmed else { continue }
        switch try await mutate(candidate, requestID: UUID(), until: confirmed) {
        case .claimed(let claim):
          // A lost claim reply can arrive from a receipt after the lease has already expired.
          guard ContinuousClock.now < confirmed else { continue }
          try await runAttempt(
            claim, leaseDeadline: confirmed, observedAt: observedAt, handler: handler)
        case .stale: continue
        default: try await Task.sleep(for: .milliseconds(250))
        }
      } catch is CancellationError {
        return
      } catch {
        do { try await Task.sleep(for: .milliseconds(250)) } catch { return }
      }
    }
  }

  private func runAttempt<Job: JobDefinition>(
    _ claim: ClaimedJob, leaseDeadline: ContinuousClock.Instant, observedAt: Int64,
    handler: @escaping @Sendable (Data, JobContext<Job>) async -> AttemptOutcome
  ) async throws {
    try Task.checkCancellation()
    let (results, result) = AsyncStream<AttemptOutcome>.makeStream(bufferingPolicy: .bufferingOldest(1))
    let local = Mutex(LocalAttempt(deadline: leaseDeadline))
    let input = claim.input
    let policy = claim.attemptPolicy
    let context = JobContext<Job>(jobID: claim.jobID, attempt: claim.attempt) { value in
      try local.withLock {
        guard $0.reporting, !Task.isCancelled, ContinuousClock.now < $0.deadline else { throw CancellationError() }
        guard $0.progress?.stage == value.stage || policy.stallMilliseconds(for: value.stage) != nil else {
          throw IndraError("The job submission does not allow progress for this stage")
        }
        if $0.progress.map({ $0 < value }) ?? true {
          $0.progress = value
          $0.progressWaiter?.finish()
          $0.progressWaiter = nil
        }
      }
    }
    defer { local.withLock { $0.reporting = false } }
    // User code may ignore cancellation. Its task can outlive the worker.
    let invocation = Task.detached(priority: Task.currentPriority) {
      defer { result.finish() }
      guard !Task.isCancelled, local.withLock({ ContinuousClock.now < $0.deadline }) else { return }
      let outcome = await handler(input, context)
      let valid = local.withLock {
        $0.reporting = false
        return ContinuousClock.now < $0.deadline
      }
      if valid { result.yield(outcome) }
    }
    let outcome = await withTaskGroup(of: Void.self, returning: AttemptOutcome?.self) { tasks in
      tasks.addTask {
        await self.renew(claim, observedAt: observedAt, local: local)
        guard !Task.isCancelled else { return }
        local.withLock { $0.shorten(to: .now) }
        result.finish()
      }
      // The handler loses its lease on time even if a renewal RPC is still in flight.
      tasks.addTask {
        while !Task.isCancelled {
          let sleeper = local.withLock { state -> Task<Void, Never>? in
            let deadline = state.deadline
            guard ContinuousClock.now < deadline else { return nil }
            let timer = Task<Void, Never> { try? await Task.sleep(until: deadline) }
            state.sleeper = timer
            return timer
          }
          guard let sleeper else { break }
          await withTaskCancellationHandler {
            await sleeper.value
          } onCancel: {
            sleeper.cancel()
          }
        }
        result.finish()
      }
      defer {
        tasks.cancelAll()
        result.finish()
      }
      var iterator = results.makeAsyncIterator()
      if let outcome = await iterator.next() { return outcome }
      tasks.cancelAll()
      local.withLock { $0.reporting = false }

      // Task.cancel() can synchronously run cancellation handlers supplied by the service.
      let (delivery, delivered) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
      Task.detached(priority: Task.currentPriority) {
        invocation.cancel()
        await invocation.value
        delivered.finish()
      }
      // Reuse the slot after cancellation delivery and callback exit. Shutdown interrupts both waits.
      var cancellation = delivery.makeAsyncIterator()
      _ = await cancellation.next()
      return nil
    }
    try Task.checkCancellation()
    guard let outcome else { return }
    let finishDeadline = local.withLock { $0.deadline }
    let finishedAt = try await leaderTime(until: finishDeadline)
    let requestID = UUID()
    var finish = JobMutation.finish(jobID: claim.jobID, token: claim.token, outcome: outcome, observedAt: finishedAt)
    // Validate before crossing the RPC boundary. An oversized handler result still closes its attempt.
    let command = try RaftMutation.job(finish).encode()
    let entry = LogEntry(
      term: .max - 1, command: command, request: RequestIdentity(client: requestID.uuidString, requestId: 0),
      isNoOp: false)
    do {
      try RaftStorage.validate(.job(finish), entry: entry, at: .max - 1)
    } catch DiskBTreeError.recordTooLarge {
      finish = .finish(
        jobID: claim.jobID, token: claim.token, outcome: .permanent(code: "result-too-large"), observedAt: finishedAt)
    }
    _ = try await mutate(finish, requestID: requestID, until: finishDeadline)
  }

  private func renew(
    _ claim: ClaimedJob, observedAt: Int64, local: borrowing Mutex<LocalAttempt>
  ) async {
    var revision: UInt64 = 1
    var expiresAt = claim.expiresAt
    var attemptDeadline = claim.attemptDeadline
    var lastSent: JobProgressValue?
    let policy = claim.attemptPolicy
    func cadence(_ window: Int64) -> Duration {
      .milliseconds(min(Self.leaseMilliseconds, window)) / 3
    }
    var interval = cadence(policy.initialMilliseconds)
    let claimStarted = local.withLock { $0.deadline } - .milliseconds(expiresAt - observedAt)
    var localLimit = claimStarted + .milliseconds(attemptDeadline - observedAt)
    var nextRenewal = claimStarted + interval
    while !Task.isCancelled {
      let deadline = local.withLock { $0.deadline }
      do {
        // A final scheduled tick can land at expiry. While the policy already caps the lease,
        // wake once on the next advance; the independent lease watchdog cancels this wait at expiry.
        if case .whileProgressing = policy, expiresAt == attemptDeadline, nextRenewal >= deadline - interval / 2 {
          let (signal, wake) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingOldest(0))
          let waiting = local.withLock {
            guard $0.progress == lastSent else { return false }
            $0.progressWaiter = wake
            return true
          }
          if waiting {
            var iterator = signal.makeAsyncIterator()
            _ = await iterator.next()
            local.withLock { $0.progressWaiter = nil }
            try Task.checkCancellation()
          }
        } else {
          try await Task.sleep(until: min(nextRenewal, deadline))
        }
        // Start the local clock before asking the leader for its time, so network latency consumes lease time.
        let started = ContinuousClock.now
        guard started < deadline else { return }
        nextRenewal = started + interval
        let sample = local.withLock { $0.progress }
        if expiresAt == attemptDeadline && sample == lastSent {
          if case .fixedTimeout = policy {
            try await Task.sleep(until: deadline)
            return
          }
          continue
        }
        let now = try await leaderTime(until: deadline)
        guard ContinuousClock.now < deadline, now < expiresAt else { return }
        let advanced = sample != lastSent ? sample : nil
        let window = advanced.flatMap { policy.stallMilliseconds(for: $0.stage) }
        let proposedLimit = window.map { started + .milliseconds($0) } ?? localLimit
        // The leader can commit a shorter deadline even if the renewal reply never reaches us.
        let until = local.withLock {
          $0.shorten(to: proposedLimit)
          return $0.deadline
        }
        let renewal = JobMutation.renew(
          jobID: claim.jobID, token: claim.token, expectedRevision: revision, expectedExpiresAt: expiresAt,
          observedAt: now, progress: advanced)
        let requestID = UUID()
        let outcome: StoreOutcome
        while true {
          do {
            outcome = try await mutate(renewal, requestID: requestID, until: until)
            break
          } catch is CancellationError {
            return
          } catch {
            guard !stopped, ContinuousClock.now < until else { return }
            try await Task.sleep(until: min(until, .now + .milliseconds(250)))
          }
        }
        guard case .renewed(let nextRevision, let expiry, let limit) = outcome,
          expiry > now, expiry <= limit
        else { return }
        let accepted = local.withLock {
          if nextRevision == revision { return ContinuousClock.now < $0.deadline }
          return Self.confirmRenewal(
            deadline: &$0.deadline, estimate: started + .milliseconds(min(expiry - now, Self.leaseMilliseconds)),
            attemptDeadline: proposedLimit, acknowledgedAt: .now)
        }
        guard accepted else { return }
        revision = nextRevision
        expiresAt = expiry
        attemptDeadline = limit
        localLimit = proposedLimit
        lastSent = sample
        if let window { interval = cadence(window) }
        nextRenewal = started + interval
      } catch is CancellationError {
        return
      } catch {
        if stopped { return }
        try? await Task.sleep(until: min(deadline, .now + min(interval, .milliseconds(250))))
      }
    }
  }

  static func confirmRenewal(
    deadline: inout ContinuousClock.Instant, estimate: ContinuousClock.Instant,
    attemptDeadline: ContinuousClock.Instant, acknowledgedAt: ContinuousClock.Instant
  ) -> Bool {
    guard acknowledgedAt < deadline else { return false }
    // Both bounds are confirmed by the store. A slower clock request can produce a shorter estimate.
    deadline = min(max(deadline, estimate), attemptDeadline)
    return true
  }
}
