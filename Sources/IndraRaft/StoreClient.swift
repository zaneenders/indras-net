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
  static let attemptMilliseconds: Int64 = 300_000

  private let transport: RaftTransport
  private let receptionist: Receptionist
  private let system: TCPActorSystem
  private let workerID: UUID
  private var registrations: [JobCapability: Int] = [:]
  private var workers: [Task<Void, Never>] = []
  private var stopped = false

  private init(context: ServiceContext, transport: RaftTransport) {
    self.transport = transport
    self.receptionist = context.receptionist
    self.system = context.actorSystem
    self.workerID = context.nodeID
  }

  static func install(in context: ServiceContext, transport: RaftTransport) async throws -> StoreClient {
    let client = StoreClient(context: context, transport: transport)
    try await context.onShutdown { await client.stop() }
    try await context.installStoreClient(client)
    return client
  }

  var hasJobHandlers: Bool { !stopped && !workers.isEmpty }

  private func stop() async {
    stopped = true
    for worker in workers { worker.cancel() }
    for worker in workers { await worker.value }
    workers.removeAll()
    registrations.removeAll()
  }

  private func request(_ request: RaftRequest, until deadline: ContinuousClock.Instant?) async throws -> RaftReply {
    try Task.checkCancellation()
    guard !stopped else { throw RaftServiceError.stopped }
    return try await transport.forward(
      RaftForward(peer: nil, group: transport.configuredStore, request: request), until: deadline)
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

  func status<Job: JobDefinition>(_ id: JobID<Job>) async throws -> JobStatus<Job.Output>? {
    guard case .job(let job, _) = try await request(.jobStatus(id.rawValue), until: nil) else {
      throw RaftServiceError.invalidState
    }
    guard let job else { return nil }
    guard job.submission.name == Job.name, job.submission.version == Job.version else {
      throw IndraError("The job ID belongs to another definition or version")
    }
    switch job.state {
    case .queued(let eligibleAt):
      return .queued(eligibleAt: Self.date(eligibleAt), attempts: job.attempts)
    case .running(let lease):
      return .running(attempt: job.attempts, leaseExpiresAt: Self.date(lease.expiresAt))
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
    handler: @escaping @Sendable (Job.Input, JobContext) async throws -> Job.Output
  ) async throws {
    guard !stopped, (1...128).contains(queue.utf8.count), (1...128).contains(Job.name.utf8.count), maxConcurrent > 0,
      maxConcurrent <= StoreService.maximumWorkerSlots - registrations.values.reduce(0, +)
    else { throw IndraError("Invalid worker definition, queue or concurrency limit") }
    let capability = JobCapability(queue: queue, name: Job.name, version: Job.version)
    guard registrations[capability] == nil else { throw IndraError("Job handler is already registered") }
    registrations[capability] = maxConcurrent
    let definition = WorkerDefinition(storeID: transport.storeID, capability: capability, maxConcurrent: maxConcurrent)
    let service = JobWorkerService(actorSystem: system, definition: definition)
    let name = "\(JobWorkerService.serviceName).\(queue).\(Job.name).v\(Job.version)"
    let key = ServiceKey<JobWorkerService>(name.utf8.count <= 128 ? name : JobWorkerService.serviceName)
    do {
      try await receptionist.register(service, with: key)
      guard !stopped else {
        await receptionist.unregister(service, from: key)
        throw RaftServiceError.stopped
      }
    } catch {
      registrations[capability] = nil
      throw error
    }
    for _ in 0..<maxConcurrent {
      workers.append(
        Task {
          await runWorker(capability: capability) { input, context in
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

  private func runWorker(
    capability: JobCapability, handler: @escaping @Sendable (Data, JobContext) async -> AttemptOutcome
  ) async {
    while !Task.isCancelled {
      do {
        let started = ContinuousClock.now
        let leaseDeadline = started + .milliseconds(Self.leaseMilliseconds)
        guard
          case .candidate(let candidate?) = try await request(
            .prepareClaim(capability, workerID: workerID), until: leaseDeadline)
        else { continue }
        guard case .claim = candidate else { throw RaftServiceError.invalidState }
        switch try await mutate(candidate, requestID: UUID(), until: leaseDeadline) {
        case .claimed(let claim):
          // A lost claim reply can arrive from a receipt after the lease has already expired.
          guard ContinuousClock.now < leaseDeadline else { continue }
          try await runAttempt(
            claim, leaseDeadline: leaseDeadline, attemptDeadline: started + .milliseconds(Self.attemptMilliseconds),
            handler: handler)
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

  private func runAttempt(
    _ claim: ClaimedJob, leaseDeadline: ContinuousClock.Instant, attemptDeadline: ContinuousClock.Instant,
    handler: @escaping @Sendable (Data, JobContext) async -> AttemptOutcome
  ) async throws {
    try Task.checkCancellation()
    let (results, result) = AsyncStream<AttemptOutcome>.makeStream(bufferingPolicy: .bufferingOldest(1))
    let confirmed = Mutex(leaseDeadline)
    let input = claim.input
    let context = JobContext(jobID: claim.jobID, attempt: claim.attempt)
    // User code may ignore cancellation. Its task can outlive the worker.
    let invocation = Task.detached(priority: Task.currentPriority) {
      defer { result.finish() }
      guard !Task.isCancelled, confirmed.withLock({ ContinuousClock.now < $0 }) else { return }
      let outcome = await handler(input, context)
      if confirmed.withLock({ ContinuousClock.now < $0 }) { result.yield(outcome) }
    }
    let outcome = await withTaskGroup(of: Void.self, returning: AttemptOutcome?.self) { tasks in
      tasks.addTask {
        await self.renew(claim, confirmed: confirmed, until: attemptDeadline)
        confirmed.withLock { $0 = .now }
        result.finish()
      }
      // The handler loses its lease on time even if a renewal RPC is still in flight.
      tasks.addTask {
        while let deadline = confirmed.withLock({ ContinuousClock.now < $0 ? $0 : nil }) {
          do { try await Task.sleep(until: deadline) } catch { return }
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
    let observedAt = try await leaderTime(until: nil)
    let requestID = UUID()
    var finish = JobMutation.finish(jobID: claim.jobID, token: claim.token, outcome: outcome, observedAt: observedAt)
    // Validate before crossing the RPC boundary. An oversized handler result still closes its attempt.
    let command = try RaftMutation.job(finish).encode()
    let entry = LogEntry(
      term: .max - 1, command: command, request: RequestIdentity(client: requestID.uuidString, requestId: 0),
      isNoOp: false)
    do {
      try RaftStorage.validate(.job(finish), entry: entry, at: .max - 1)
    } catch DiskBTreeError.recordTooLarge {
      finish = .finish(
        jobID: claim.jobID, token: claim.token, outcome: .permanent(code: "result-too-large"), observedAt: observedAt)
    }
    _ = try await mutate(finish, requestID: requestID, until: nil)
  }

  private func renew(
    _ claim: ClaimedJob, confirmed: borrowing Mutex<ContinuousClock.Instant>,
    until attemptDeadline: ContinuousClock.Instant
  ) async {
    var previous = claim.expiresAt
    let interval = Duration.milliseconds(Self.leaseMilliseconds / 3)
    var nextRenewal = confirmed.withLock { $0 } - interval * 2
    while previous < claim.attemptDeadline, !Task.isCancelled {
      let deadline = confirmed.withLock { $0 }
      do {
        try await Task.sleep(until: min(nextRenewal, deadline))
        // The leader samples its clock after this instant. Include request and acknowledgment latency in the lease.
        let started = ContinuousClock.now
        guard started < deadline else { return }
        nextRenewal = started + interval
        let now = try await leaderTime(until: deadline)
        guard ContinuousClock.now < deadline, now < claim.attemptDeadline else { return }
        let expiresAt = min(now + Self.leaseMilliseconds, claim.attemptDeadline)
        guard expiresAt > previous else { continue }
        let outcome = try await mutate(
          .renew(jobID: claim.jobID, token: claim.token, expiresAt: expiresAt), requestID: UUID(), until: deadline)
        guard case .accepted = outcome else { return }
        let estimate = started + .milliseconds(expiresAt - now)
        let accepted = confirmed.withLock {
          Self.confirmRenewal(deadline: &$0, estimate: estimate, attemptDeadline: attemptDeadline, acknowledgedAt: .now)
        }
        guard accepted else { return }
        previous = expiresAt
      } catch is CancellationError {
        return
      } catch {
        if stopped { return }
      }
    }
    // The store already granted the final renewal. Keep the handler running through its confirmed lease.
    try? await Task.sleep(until: confirmed.withLock { $0 })
  }

  static func confirmRenewal(
    deadline: inout ContinuousClock.Instant, estimate: ContinuousClock.Instant,
    attemptDeadline: ContinuousClock.Instant, acknowledgedAt: ContinuousClock.Instant
  ) -> Bool {
    guard acknowledgedAt < deadline else { return false }
    // Each estimate is a lower bound. A slower clock request can produce a shorter one.
    deadline = max(deadline, min(estimate, attemptDeadline))
    return true
  }
}
