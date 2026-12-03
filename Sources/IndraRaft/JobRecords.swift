import Foundation
import IndraRuntime

struct StoreCondition: Codable, Equatable, Sendable {
  let key: String
  let equals: RaftValue?
}

enum StoreWrite: Codable, Equatable, Sendable {
  case put(key: String, value: RaftValue)
  case delete(key: String)
}

struct StoreBatch: Codable, Equatable, Sendable {
  let conditions: [StoreCondition]
  let writes: [StoreWrite]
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
  case legacyClaim(
    jobID: UUID, workerID: UUID, observedAt: UnixMilliseconds,
    expiresAt: UnixMilliseconds, attemptDeadline: UnixMilliseconds)
  case renew(jobID: UUID, token: UInt64, expiresAt: UnixMilliseconds)
  case finish(jobID: UUID, token: UInt64, outcome: AttemptOutcome, observedAt: UnixMilliseconds)
  case expire(jobID: UUID, token: UInt64, expectedRevision: UInt64, observedAt: UnixMilliseconds)

  // A distinct tag makes older replicas reject claims whose attempt check they cannot apply.
  private enum CodingKeys: String, CodingKey {
    case enqueue, renew, finish, expire
    case claim = "claimAttempt"
    case legacyClaim = "claim"
  }
}

struct JobLease: Codable, Equatable, Sendable {
  let workerID: UUID
  let token: UInt64
  var revision: UInt64
  let startedAt: UnixMilliseconds
  var expiresAt: UnixMilliseconds
  let attemptDeadline: UnixMilliseconds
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
}

struct ClaimedJob: Codable, Equatable, Sendable {
  let jobID: UUID
  let input: Data
  let attempt: UInt32
  let token: UInt64
  let expiresAt: UnixMilliseconds
  let attemptDeadline: UnixMilliseconds
}

enum StoreOutcome: Codable, Equatable, Sendable {
  case accepted
  case claimed(ClaimedJob)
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
