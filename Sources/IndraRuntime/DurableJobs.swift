public import Foundation

/// The raw value orders stages within an attempt and is part of the job's versioned wire format.
public protocol JobStage: RawRepresentable, CaseIterable, Hashable, Codable, Sendable where RawValue == UInt8 {}

public enum NoJobStage: JobStage {
  public init?(rawValue: UInt8) { return nil }
  public var rawValue: UInt8 { switch self {} }
}

public enum JobAttemptPolicy<Stage: JobStage>: Sendable {
  case fixedTimeout(Duration)
  case whileProgressing(startWithin: Duration, stallAfter: [Stage: Duration])
}

public protocol JobDefinition: Sendable {
  associatedtype Input: Codable & Sendable
  associatedtype Output: Codable & Sendable
  associatedtype Stage: JobStage
  static var name: String { get }
  static var version: UInt32 { get }
  static var attemptPolicy: JobAttemptPolicy<Stage> { get }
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

package struct JobProgressValue: Codable, Comparable, Sendable {
  package let stage: UInt8
  package let completed: UInt64

  package init(stage: UInt8, completed: UInt64) {
    self.stage = stage
    self.completed = completed
  }

  package static func < (lhs: Self, rhs: Self) -> Bool {
    (lhs.stage, lhs.completed) < (rhs.stage, rhs.completed)
  }
}

public struct JobContext<Job: JobDefinition>: Sendable {
  public let jobID: UUID
  public let attempt: UInt32
  private let reporter: @Sendable (JobProgressValue) throws -> Void

  package init(jobID: UUID, attempt: UInt32, report: @escaping @Sendable (JobProgressValue) throws -> Void) {
    self.jobID = jobID
    self.attempt = attempt
    self.reporter = report
  }

  /// Coalesces local progress for the next lease renewal. Units must increase within a stage.
  public func report(stage: Job.Stage, completed: UInt64) throws {
    try reporter(JobProgressValue(stage: stage.rawValue, completed: completed))
  }
}

public enum JobFailure: Error, Sendable {
  case retryable(code: String)
  case permanent(code: String)
}

public struct JobProgress<Stage: JobStage>: Equatable, Sendable {
  public let stage: Stage
  public let completed: UInt64
  public let lastAdvancedAt: Date

  public init(stage: Stage, completed: UInt64, lastAdvancedAt: Date) {
    self.stage = stage
    self.completed = completed
    self.lastAdvancedAt = lastAdvancedAt
  }
}

public enum JobStatus<Job: JobDefinition>: Sendable {
  case queued(eligibleAt: Date, attempts: UInt32)
  case running(attempt: UInt32, leaseExpiresAt: Date, progress: JobProgress<Job.Stage>?)
  case succeeded(Job.Output, attempts: UInt32)
  case failed(code: String, attempts: UInt32)
}

public protocol DurableJobs: Sendable {
  func status<Job: JobDefinition>(_ id: JobID<Job>) async throws -> JobStatus<Job>?
  func register<Job: JobDefinition>(
    _ job: Job.Type, queue: String, maxConcurrent: Int,
    handler: @escaping @Sendable (Job.Input, JobContext<Job>) async throws -> Job.Output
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
