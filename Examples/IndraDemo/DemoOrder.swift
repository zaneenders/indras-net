import Foundation
import IndraNode

private enum PackingSlip: JobDefinition {
  struct Input: Codable, Sendable {
    let order: Int
    let quantity: Int
    let item: String
  }

  typealias Output = String
  enum Stage: UInt8, JobStage {
    case packing = 1
    case labeling = 2
  }

  static let name = "packing-slip"
  static let version: UInt32 = 2
  static let attemptPolicy = JobAttemptPolicy<Stage>.whileProgressing(
    startWithin: .seconds(9), stallAfter: [.packing: .seconds(9), .labeling: .seconds(9)])
}

actor DemoOrders {
  private struct Order: Sendable {
    let number: Int
    let job: JobID<PackingSlip>
    var name: String { "Order \(number)" }
    var key: String { "orders/\(job.rawValue.uuidString)" }
  }

  private struct Submission: Sendable {
    let order: Order
    let batch: StateBatch
    let requestID: UUID
  }

  private struct RunningAttempt: Hashable {
    let job: UUID
    let attempt: UInt32
  }

  static let queue = "orders"
  private var orders: [Order] = []
  private var lastSubmission: Submission?
  private var terminalStates: [UUID: String] = [:]
  private var running: [String: Set<RunningAttempt>] = [:]

  func create(in context: ServiceContext) async throws -> String {
    let order = Order(number: orders.count + 1, job: JobID(UUID()))
    let job = try JobSubmission(
      order.job, input: PackingSlip.Input(order: order.number, quantity: 2, item: "field guides"),
      options: JobOptions(
        queue: Self.queue, notBefore: .now.addingTimeInterval(2), maximumAttempts: 3,
        initialRetryDelay: .seconds(1), maximumRetryDelay: .seconds(4)))
    var batch = StateBatch()
    batch.require(order.key, equals: nil)
    batch.put(order.key, value: .string("accepted"))
    batch.enqueue(job)
    let submission = Submission(order: order, batch: batch, requestID: UUID())
    orders.append(order)
    // Keep the exact request even if its reply is lost.
    lastSubmission = submission
    try await context.state.commit(batch, requestID: submission.requestID)
    return "\(order.name) accepted and packing job queued."
  }

  func replay(in context: ServiceContext) async throws -> String {
    guard let submission = lastSubmission else { throw IndraError("Create an order to replay its request.") }
    try await context.state.commit(submission.batch, requestID: submission.requestID)
    return "\(submission.order.name) accepted with its original request \(submission.requestID)."
  }

  func submit(in context: ServiceContext) async throws -> String {
    if lastSubmission != nil { return try await replay(in: context) }
    return try await create(in: context)
  }

  nonisolated func worker(named name: String, maxConcurrent: Int) -> ServiceInstaller {
    { context in
      try await context.jobs.register(PackingSlip.self, queue: Self.queue, maxConcurrent: maxConcurrent) {
        input, attempt in
        let active = RunningAttempt(job: attempt.jobID, attempt: attempt.attempt)
        await self.beganWork(active, on: name)
        defer { await self.finishedWork(active, on: name) }
        try attempt.report(stage: .packing, completed: 0)
        try await Task.sleep(for: .seconds(4))
        try attempt.report(stage: .labeling, completed: 0)
        try await Task.sleep(for: .seconds(4))
        return "\(name) packed \(input.quantity) \(input.item) for order \(input.order)"
      }
    }
  }

  private func beganWork(_ active: RunningAttempt, on name: String) {
    running[name, default: []].insert(active)
  }

  private func finishedWork(_ active: RunningAttempt, on name: String) {
    running[name]?.remove(active)
    if running[name]?.isEmpty == true { running[name] = nil }
  }

  func workerActivity() -> [String: [UUID]] { running.mapValues { $0.map(\.job) } }

  func jobNames() -> [UUID: String] {
    Dictionary(uniqueKeysWithValues: orders.map { ($0.job.rawValue, $0.name) })
  }

  func jobRows(in context: ServiceContext) async throws -> [String] {
    let jobs = try await context.jobs
    var rows: [String] = []
    for order in orders.suffix(6).reversed() {
      let state = try await describe(order, in: jobs)
      rows.append("\(order.name)  \(state)")
    }
    return rows
  }

  func show(in context: ServiceContext) async throws -> String {
    guard let submission = lastSubmission else { return "No orders yet." }
    let order = submission.order
    let status: String
    switch try await context.state.value(for: order.key) {
    case .string(let value): status = value
    case nil: status = "absent"
    case .document: throw IndraError("Expected a string for the order status")
    }
    let state = try await describe(order, in: context.jobs)
    return """
      \(order.name)  key=\(order.key)  state=\(status)  request=\(submission.requestID)
      Job  id=\(order.job.rawValue)  \(state)
      """
  }

  private func describe(_ order: Order, in jobs: any DurableJobs) async throws -> String {
    let id = order.job.rawValue
    if let cached = terminalStates[id] { return cached }
    switch try await jobs.status(order.job) {
    case nil:
      return "Awaiting commit"
    case .queued(_, let attempts):
      return "Queued  ·  attempts \(attempts)"
    case .running(let attempt, _, let progress):
      let stage = progress.map { "  ·  \($0.stage)" } ?? ""
      return "Running  ·  attempt \(attempt)\(stage)"
    case .succeeded(let output, let attempts):
      let state = "Done  ·  attempts \(attempts)  ·  \(output)"
      terminalStates[id] = state
      return state
    case .failed(let code, let attempts):
      let state = "Failed  ·  attempts \(attempts)  ·  \(code)"
      terminalStates[id] = state
      return state
    }
  }
}
