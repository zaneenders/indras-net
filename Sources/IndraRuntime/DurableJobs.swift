public import Foundation

public protocol JobDefinition: Sendable {
  associatedtype Input: Codable & Sendable
  associatedtype Output: Codable & Sendable
  static var name: String { get }
  static var version: UInt32 { get }
}

public struct JobID<Job: JobDefinition>: Hashable, Sendable {
  public let rawValue: UUID

  public init(_ rawValue: UUID) {
    self.rawValue = rawValue
  }
}

public struct JobOptions: Sendable {
  public let queue: String
  public let notBefore: Date
  public let maximumAttempts: UInt32
  public let initialRetryDelay: Duration
  public let maximumRetryDelay: Duration

  public init(
    queue: String, notBefore: Date, maximumAttempts: UInt32,
    initialRetryDelay: Duration, maximumRetryDelay: Duration
  ) {
    self.queue = queue
    self.notBefore = notBefore
    self.maximumAttempts = maximumAttempts
    self.initialRetryDelay = initialRetryDelay
    self.maximumRetryDelay = maximumRetryDelay
  }
}

public struct JobContext: Sendable {
  public let jobID: UUID
  public let attempt: UInt32

  package init(jobID: UUID, attempt: UInt32) {
    self.jobID = jobID
    self.attempt = attempt
  }
}

public enum JobFailure: Error, Sendable {
  case retryable(code: String)
  case permanent(code: String)
}

public enum JobStatus<Output: Sendable>: Sendable {
  case queued(eligibleAt: Date, attempts: UInt32)
  case running(attempt: UInt32, leaseExpiresAt: Date)
  case succeeded(Output, attempts: UInt32)
  case failed(code: String, attempts: UInt32)
}

public protocol DurableJobs: Sendable {
  func status<Job: JobDefinition>(_ id: JobID<Job>) async throws -> JobStatus<Job.Output>?
  func register<Job: JobDefinition>(
    _ job: Job.Type, queue: String, maxConcurrent: Int,
    handler: @escaping @Sendable (Job.Input, JobContext) async throws -> Job.Output
  ) async throws
}

public enum StateWriteError: Error, Equatable, Sendable {
  case conditionFailed
  case requestConflict
}

public protocol StateClient: Sendable {
  func value(for key: String) async throws -> StateValue?
  /// Reads up to 100 keys from one committed snapshot. Missing keys are omitted. Oversized replies throw `batchTooLarge`.
  func values(for keys: [String]) async throws -> [String: StateValue]
  /// Reads a half-open key range in ascending order. A later state write invalidates the cursor.
  /// Pages contain up to `limit` entries (1...100) and may end earlier to fit the reply budget.
  func scan(in range: Range<String>, after cursor: StateCursor?, limit: Int) async throws -> StatePage
  func commit(_ batch: StateBatch, requestID: UUID) async throws
}

public struct StateBatch: Sendable {
  package enum Write: Sendable {
    case put(String, StateValue)
    case delete(String)
  }

  package private(set) var conditions: [(key: String, equals: StateValue?)] = []
  package private(set) var writes: [Write] = []
  package private(set) var jobs: [JobSubmission] = []

  public init() {}

  public mutating func require(_ key: String, equals value: StateValue?) {
    conditions.append((key, value))
  }

  public mutating func put(_ key: String, value: StateValue) {
    writes.append(.put(key, value))
  }

  public mutating func delete(_ key: String) {
    writes.append(.delete(key))
  }

  package mutating func enqueue<Job: JobDefinition>(
    _ id: JobID<Job>, input: Job.Input, options: JobOptions
  ) throws {
    enqueue(try JobSubmission(id, input: input, options: options))
  }

  public mutating func enqueue(_ submission: JobSubmission) {
    jobs.append(submission)
  }
}
