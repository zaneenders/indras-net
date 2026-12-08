import Foundation
import IndraRuntime

struct StoreCondition<Value: Codable & Equatable & Sendable>: Codable, Equatable, Sendable {
  let key: String
  let equals: Value?
}

enum StoreWrite<Value: Codable & Equatable & Sendable>: Codable, Equatable, Sendable {
  case put(key: String, value: Value)
  case delete(key: String)
}

typealias StoreBatch = MutationBatch<RaftValue>

struct MutationBatch<Value: Codable & Equatable & Sendable>: Codable, Equatable, Sendable {
  let conditions: [StoreCondition<Value>]
  let writes: [StoreWrite<Value>]
  let jobs: [JobSubmission]
}

enum AttemptOutcome: Codable, Equatable, Sendable {
  case succeeded(output: Data)
  case retryable(code: String)
  case permanent(code: String)
  case leaseExpired
}

enum JobMutation: Codable, Equatable, Sendable {
  case enqueue(JobSubmission)
  case claim(
    jobID: UUID, workerID: UUID, expectedAttempts: UInt32, observedAt: UnixMilliseconds,
    expiresAt: UnixMilliseconds, attemptDeadline: UnixMilliseconds)
  case renew(
    jobID: UUID, token: UInt64, expectedRevision: UInt64, expectedExpiresAt: UnixMilliseconds,
    observedAt: UnixMilliseconds, progress: JobProgressValue?)
  case finish(jobID: UUID, token: UInt64, outcome: AttemptOutcome, observedAt: UnixMilliseconds)
  case expire(jobID: UUID, token: UInt64, expectedRevision: UInt64, observedAt: UnixMilliseconds)

  private enum CodingKeys: String, CodingKey {
    case enqueue, renew, finish, expire
    case claim = "claimAttempt"
  }
}

struct LeaseProgress: Codable, Equatable, Sendable {
  let value: JobProgressValue
  let lastAdvancedAt: UnixMilliseconds
}

struct JobLease: Codable, Equatable, Sendable {
  let workerID: UUID
  let token: UInt64
  var revision: UInt64
  let startedAt: UnixMilliseconds
  var expiresAt: UnixMilliseconds
  var attemptDeadline: UnixMilliseconds
  var progress: LeaseProgress?

  static func deadline(from time: UnixMilliseconds, after milliseconds: Int64) -> UnixMilliseconds {
    precondition(milliseconds > 0)
    let (deadline, overflow) = time.addingReportingOverflow(milliseconds)
    return overflow ? .max : deadline
  }
}

struct JobExpiry: Codable, Equatable, Sendable {
  let jobID: UUID
  let token: UInt64
  let revision: UInt64
  let expiresAt: UnixMilliseconds
}

struct JobAttempt: Codable, Equatable, Sendable {
  let jobID: UUID
  let number: UInt32
  let workerID: UUID
  let startedAt: UnixMilliseconds
  let finishedAt: UnixMilliseconds?
  let outcome: AttemptOutcome?
}

enum StoredJobState: Codable, Equatable, Sendable {
  case queued(eligibleAt: UnixMilliseconds)
  case running(JobLease)
  case succeeded(Data)
  case failed(String)
}

struct StoredJob: Codable, Equatable, Sendable {
  let submission: JobSubmission
  let attempts: UInt32
  let state: StoredJobState

  var summary: JobSummary {
    JobSummary(name: submission.name, version: submission.version, attempts: attempts, state: state)
  }
}

struct JobSummary: Codable, Equatable, Sendable {
  let name: String
  let version: UInt32
  let attempts: UInt32
  let state: StoredJobState
}

struct ClaimedJob: Codable, Equatable, Sendable {
  let jobID: UUID
  let input: Data
  let attempt: UInt32
  let token: UInt64
  let expiresAt: UnixMilliseconds
  let attemptDeadline: UnixMilliseconds
  let attemptPolicy: StoredJobAttemptPolicy
}

enum StoreOutcome: Codable, Equatable, Sendable {
  case accepted
  case claimed(ClaimedJob)
  case renewed(revision: UInt64, expiresAt: UnixMilliseconds, attemptDeadline: UnixMilliseconds)
  case conditionFailed
  case rejected(String)
  case stale
  case membershipTimedOut
}

enum JobPartition: String, CaseIterable, Codable, Sendable {
  case submission, jobState, jobAttempt, jobReady, jobWake, jobLease, jobCount, queueJob
}

enum JobRow: Codable, Equatable, Sendable {
  case submission(JobSubmission)
  case state(attempts: UInt32, state: StoredJobState)
  case attempt(JobAttempt)
  case expiry(JobExpiry)
  case ready(id: UUID, eligibleAt: UnixMilliseconds)
  case id(UUID)
  case count(Int)
}

struct JobSnapshotRow: Codable, Sendable {
  let partition: JobPartition
  let key: String
  let row: JobRow
}
