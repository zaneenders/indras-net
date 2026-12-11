import BTree
import Foundation
import IndraRuntime

extension RaftStorage {
  static let maximumQueueDepth = 4_096
  static let maximumConcurrentLeases = 256
  static let retainedAttempts: UInt32 = 16

  private static func component(_ value: String) -> String {
    Data(value.precomposedStringWithCanonicalMapping.utf8).base64EncodedString() + "."
  }

  private static func numberKey(_ value: UInt64) -> String {
    let hex = String(value, radix: 16)
    return String(repeating: "0", count: 16 - hex.utf8.count) + hex
  }

  // Flipping the sign bit preserves chronological order across the Unix epoch.
  private static func timeKey(_ value: UnixMilliseconds) -> String {
    numberKey(UInt64(bitPattern: value) ^ (1 << 63)) + "."
  }

  private static func capability(queue: String, name: String, version: UInt32) -> String {
    component(queue) + component(name) + numberKey(UInt64(version)) + "."
  }

  private static func write(
    _ row: JobRow, _ partition: JobPartition, key: String, in transaction: inout Tree.WriteTransaction
  ) async throws {
    try await transaction.updateValue(.job(row), for: partition.rawValue, sortKey: key)
  }

  private static func remove(
    _ partition: JobPartition, key: String, in transaction: inout Tree.WriteTransaction
  ) async throws {
    guard try await transaction.removeValue(for: partition.rawValue, sortKey: key) != nil
    else { throw RaftServiceError.invalidState }
  }

  private static func count(_ key: String, in transaction: borrowing Tree.WriteTransaction) async throws -> Int {
    switch try await transaction.value(for: JobPartition.jobCount.rawValue, sortKey: key) {
    case nil: return 0
    case .job(.count(let value)) where value > 0: return value
    default: throw RaftServiceError.invalidState
    }
  }

  private static func setCount(
    _ value: Int, key: String, in transaction: inout Tree.WriteTransaction
  ) async throws {
    guard value >= 0 else { throw RaftServiceError.invalidState }
    if value == 0 {
      try await remove(.jobCount, key: key, in: &transaction)
    } else {
      try await write(.count(value), .jobCount, key: key, in: &transaction)
    }
  }

  private static func readyKey(_ job: JobSubmission, date: UnixMilliseconds) -> String {
    capability(queue: job.queue, name: job.name, version: job.version) + timeKey(date) + job.id.uuidString
  }

  // Check derived records before accepting the command. A later claim must fit even if its input
  // approaches the B-tree's single-record limit.
  static func validateSubmission(_ job: JobSubmission) throws {
    try Tree.validateInlineRecord(
      .job(.submission(job)), for: JobPartition.submission.rawValue, sortKey: job.id.uuidString)
    try Tree.validateInlineRecord(
      .job(.ready(id: job.id, eligibleAt: .max)), for: JobPartition.jobReady.rawValue,
      sortKey: readyKey(job, date: .max))
    let claim = ClaimedJob(
      jobID: job.id, input: job.input, attempt: .max, token: .max, expiresAt: .max, attemptDeadline: .max,
      attemptPolicy: job.attemptPolicy)
    let receipt = RaftReceipt(
      digest: Data(repeating: 0, count: 32), index: .max, removed: nil, outcome: .claimed(claim))
    try Tree.validateInlineRecord(.receipt(receipt), for: "request", sortKey: job.id.uuidString)
  }

  static func validateFinish(_ id: UUID, outcome: AttemptOutcome) throws {
    let attempt = JobAttempt(
      jobID: id, number: .max, workerID: id, startedAt: .max, finishedAt: .max, outcome: outcome)
    try Tree.validateInlineRecord(
      .job(.attempt(attempt)), for: JobPartition.jobAttempt.rawValue, sortKey: id.uuidString + numberKey(.max))
  }

  static func validateSnapshotJob(_ entry: JobSnapshotRow) throws {
    let key = entry.key
    let valid: Bool
    switch (entry.partition, entry.row) {
    case (.submission, .submission(let job)):
      valid = key == job.id.uuidString && job.attemptPolicy.isValid
    case (.jobState, .state(let attempts, let state)):
      guard UUID(uuidString: key)?.uuidString == key else { throw RaftServiceError.invalidState }
      switch state {
      case .queued: valid = true
      case .running(let lease):
        valid =
          attempts > 0 && lease.token == UInt64(attempts) && lease.revision > 0
          && lease.startedAt < lease.expiresAt && lease.expiresAt <= lease.attemptDeadline
          && (lease.progress.map { lease.startedAt <= $0.lastAdvancedAt && $0.lastAdvancedAt < lease.expiresAt } ?? true)
      case .failed, .succeeded: valid = attempts > 0
      }
    case (.jobAttempt, .attempt(let attempt)):
      valid =
        attempt.number > 0 && key == attempt.jobID.uuidString + numberKey(UInt64(attempt.number))
        && (attempt.outcome == nil) == (attempt.finishedAt == nil)
    case (.jobReady, .ready(let id, let date)):
      valid = key.hasSuffix(timeKey(date) + id.uuidString)
    case (.jobWake, .ready(let id, let date)):
      valid = key == timeKey(date) + id.uuidString
    case (.jobLease, .expiry(let expiry)):
      valid = expiry.token > 0 && expiry.revision > 0 && key == timeKey(expiry.expiresAt) + expiry.jobID.uuidString
    case (.jobCount, .count(let count)):
      valid =
        count > 0
        && (key == "leases" ? count <= maximumConcurrentLeases : key.hasSuffix(".") && count <= maximumQueueDepth)
    case (.queueJob, .id(let id)):
      valid = key.hasSuffix("." + id.uuidString)
    default:
      valid = false
    }
    guard valid else { throw RaftServiceError.invalidState }
  }

  private static func queue(
    _ job: JobSubmission, date: UnixMilliseconds, attempts: UInt32, in transaction: inout Tree.WriteTransaction
  ) async throws {
    let key = job.id.uuidString
    let row = JobRow.ready(id: job.id, eligibleAt: date)
    try await write(row, .jobReady, key: readyKey(job, date: date), in: &transaction)
    try await write(row, .jobWake, key: timeKey(date) + key, in: &transaction)
    try await write(.state(attempts: attempts, state: .queued(eligibleAt: date)), .jobState, key: key, in: &transaction)
  }

  static func apply(_ batch: MutationBatch<ValueReference>, in transaction: inout Tree.WriteTransaction) async throws
    -> StoreOutcome
  {
    for condition in batch.conditions {
      let current = try await transaction.value(for: "data", sortKey: condition.key)
      switch (current, condition.equals) {
      case (nil, nil): break
      case (.value(let actual), let expected?):
        if actual != expected {
          // StateValue equality includes canonically equivalent Unicode strings.
          guard case .body(let lhs) = try await transaction.value(for: "body", sortKey: actual.key),
            case .body(let rhs) = try await transaction.value(for: "body", sortKey: expected.key)
          else { throw RaftServiceError.invalidState }
          let decoder = JSONDecoder()
          guard try decoder.decode(RaftValue.self, from: lhs) == decoder.decode(RaftValue.self, from: rhs)
          else { return .conditionFailed }
        }
      case (nil, .some), (.value, nil): return .conditionFailed
      default: throw RaftServiceError.invalidState
      }
    }
    var queueCounts: [String: Int] = [:]
    var ids = Set<UUID>()
    for job in batch.jobs {
      guard !job.name.isEmpty, !job.queue.isEmpty, job.name.utf8.count <= 128, job.queue.utf8.count <= 128,
        job.maximumAttempts > 0, job.initialRetryDelayMilliseconds >= 0, job.attemptPolicy.isValid,
        job.maximumRetryDelayMilliseconds >= job.initialRetryDelayMilliseconds
      else { return .rejected("Invalid job options") }
      guard ids.insert(job.id).inserted,
        try await transaction.value(for: JobPartition.submission.rawValue, sortKey: job.id.uuidString) == nil
      else { return .rejected("Job ID already exists") }
      let queueKey = component(job.queue)
      let depth: Int
      if let prior = queueCounts[queueKey] { depth = prior } else { depth = try await count(queueKey, in: transaction) }
      guard depth < maximumQueueDepth else { return .rejected("Queue is full") }
      queueCounts[queueKey] = depth + 1
    }

    for write in batch.writes {
      switch write {
      case .put(let key, let value): try await setValue(value, for: key, bodies: [:], in: &transaction)
      case .delete(let key): try await setValue(nil, for: key, bodies: [:], in: &transaction)
      }
    }
    for job in batch.jobs {
      let key = job.id.uuidString
      try await write(.submission(job), .submission, key: key, in: &transaction)
      try await write(.id(job.id), .queueJob, key: component(job.queue) + key, in: &transaction)
      try await queue(job, date: job.notBefore, attempts: 0, in: &transaction)
    }
    for (key, depth) in queueCounts.sorted(by: { $0.key < $1.key }) {
      try await setCount(depth, key: key, in: &transaction)
    }
    return .accepted
  }

  static func apply(_ mutation: JobMutation, in transaction: inout Tree.WriteTransaction) async throws -> StoreOutcome {
    let id: UUID
    switch mutation {
    case .enqueue(let job):
      return try await apply(MutationBatch(conditions: [], writes: [], jobs: [job]), in: &transaction)
    case .claim(let jobID, _, _, _, _, _),
      .renew(let jobID, _, _, _, _, _), .finish(let jobID, _, _, _), .expire(let jobID, _, _, _):
      id = jobID
    }
    let key = id.uuidString
    guard let row = try await transaction.value(for: JobPartition.jobState.rawValue, sortKey: key) else {
      guard try await transaction.value(for: JobPartition.submission.rawValue, sortKey: key) == nil
      else { throw RaftServiceError.invalidState }
      return .stale
    }
    guard case .job(.state(let attempts, let state)) = row
    else { throw RaftServiceError.invalidState }

    switch mutation {
    case .claim(_, let worker, let expectedAttempts, let observed, let expires, let deadline):
      let job = try await submission(key: key, in: transaction)
      guard attempts == expectedAttempts, case .queued(let eligibleAt) = state, eligibleAt <= observed,
        attempts < job.maximumAttempts,
        observed < expires, expires <= deadline,
        expires <= JobLease.deadline(from: observed, after: StoreClient.leaseMilliseconds),
        deadline <= JobLease.deadline(from: observed, after: job.attemptPolicy.initialMilliseconds)
      else { return .stale }
      let active = try await count("leases", in: transaction)
      guard active < maximumConcurrentLeases else { return .stale }
      let next = attempts + 1
      let lease = JobLease(
        workerID: worker, token: UInt64(next), revision: 1, startedAt: observed,
        expiresAt: expires, attemptDeadline: deadline, progress: nil)
      let attempt = JobAttempt(
        jobID: id, number: next, workerID: worker, startedAt: observed, finishedAt: nil, outcome: nil)
      try await remove(.jobReady, key: readyKey(job, date: eligibleAt), in: &transaction)
      try await remove(.jobWake, key: timeKey(eligibleAt) + key, in: &transaction)
      try await record(lease, for: id, attempts: next, in: &transaction)
      try await write(.attempt(attempt), .jobAttempt, key: key + numberKey(UInt64(next)), in: &transaction)
      if next > retainedAttempts {
        try await remove(.jobAttempt, key: key + numberKey(UInt64(next - retainedAttempts)), in: &transaction)
      }
      try await setCount(active + 1, key: "leases", in: &transaction)
      return .claimed(
        ClaimedJob(
          jobID: id, input: job.input, attempt: next, token: lease.token,
          expiresAt: expires, attemptDeadline: deadline, attemptPolicy: job.attemptPolicy))
    case .renew(_, let token, let revision, let expires, let observed, let sample):
      guard case .running(var lease) = state, lease.token == token, lease.revision == revision,
        lease.expiresAt == expires, observed < expires
      else { return .stale }
      let previous = lease
      if let sample {
        let timeout: Int64
        if let last = lease.progress, last.value.stage == sample.stage {
          // The persisted interval suffices for this stage, even if the deadline saturated at Int64.max.
          let (window, overflow) = lease.attemptDeadline.subtractingReportingOverflow(last.lastAdvancedAt)
          guard !overflow, window > 0 else { throw RaftServiceError.invalidState }
          timeout = window
        } else {
          let policy = try await submission(key: key, in: transaction).attemptPolicy
          guard let window = policy.stallMilliseconds(for: sample.stage) else { return .stale }
          timeout = window
        }
        if lease.progress.map({ sample > $0.value }) ?? true {
          // A new leader's UTC clock can lag the last committed observation.
          let advancedAt = max(observed, lease.progress?.lastAdvancedAt ?? lease.startedAt)
          lease.progress = LeaseProgress(value: sample, lastAdvancedAt: advancedAt)
          lease.attemptDeadline = JobLease.deadline(from: advancedAt, after: timeout)
        }
      }
      let grant = JobLease.deadline(from: observed, after: StoreClient.leaseMilliseconds)
      lease.expiresAt = min(max(expires, grant), lease.attemptDeadline)
      if lease == previous {
        return .renewed(revision: revision, expiresAt: expires, attemptDeadline: lease.attemptDeadline)
      }
      guard revision < .max else { return .stale }
      try await remove(.jobLease, key: timeKey(expires) + key, in: &transaction)
      lease.revision += 1
      try await record(lease, for: id, attempts: attempts, in: &transaction)
      return .renewed(revision: lease.revision, expiresAt: lease.expiresAt, attemptDeadline: lease.attemptDeadline)
    case .finish(_, let token, let outcome, let observed):
      guard case .running(let lease) = state, lease.token == token, outcome != .leaseExpired,
        observed < lease.expiresAt
      else { return .stale }
      let job = try await submission(key: key, in: transaction)
      return try await close(
        job, lease: lease, attempts: attempts, outcome: outcome, observed: observed, in: &transaction)
    case .expire(_, let token, let revision, let observed):
      guard case .running(let lease) = state, lease.token == token, lease.revision == revision,
        observed >= lease.expiresAt
      else { return .stale }
      let job = try await submission(key: key, in: transaction)
      return try await close(
        job, lease: lease, attempts: attempts, outcome: .leaseExpired, observed: observed, in: &transaction)
    case .enqueue: throw RaftServiceError.invalidState
    }
  }

  private static func submission(key: String, in transaction: borrowing Tree.WriteTransaction) async throws
    -> JobSubmission
  {
    guard
      case .job(.submission(let job)) = try await transaction.value(
        for: JobPartition.submission.rawValue, sortKey: key)
    else { throw RaftServiceError.invalidState }
    return job
  }

  private static func record(
    _ lease: JobLease, for id: UUID, attempts: UInt32, in transaction: inout Tree.WriteTransaction
  ) async throws {
    let expiry = JobExpiry(jobID: id, token: lease.token, revision: lease.revision, expiresAt: lease.expiresAt)
    try await write(.expiry(expiry), .jobLease, key: timeKey(lease.expiresAt) + id.uuidString, in: &transaction)
    try await write(.state(attempts: attempts, state: .running(lease)), .jobState, key: id.uuidString, in: &transaction)
  }

  private static func close(
    _ job: JobSubmission, lease: JobLease, attempts: UInt32, outcome: AttemptOutcome, observed: UnixMilliseconds,
    in transaction: inout Tree.WriteTransaction
  ) async throws -> StoreOutcome {
    let key = job.id.uuidString
    let attempt = JobAttempt(
      jobID: job.id, number: attempts, workerID: lease.workerID, startedAt: lease.startedAt,
      finishedAt: observed, outcome: outcome)
    try await write(.attempt(attempt), .jobAttempt, key: key + numberKey(UInt64(attempts)), in: &transaction)
    try await remove(.jobLease, key: timeKey(lease.expiresAt) + key, in: &transaction)
    let remaining = try await count("leases", in: transaction) - 1
    try await setCount(remaining, key: "leases", in: &transaction)

    let terminal: StoredJobState
    switch outcome {
    case .succeeded(let output): terminal = .succeeded(output)
    case .permanent(let code): terminal = .failed(code)
    case .retryable, .leaseExpired:
      if attempts < job.maximumAttempts {
        let delay = retryDelay(job, attempt: attempts)
        let (eligible, overflow) = observed.addingReportingOverflow(delay)
        try await queue(job, date: overflow ? .max : eligible, attempts: attempts, in: &transaction)
        return .accepted
      }
      if case .retryable(let code) = outcome { terminal = .failed(code) } else { terminal = .failed("leaseExpired") }
    }
    try await write(.state(attempts: attempts, state: terminal), .jobState, key: key, in: &transaction)
    let queueKey = component(job.queue)
    let depth = try await count(queueKey, in: transaction) - 1
    try await setCount(depth, key: queueKey, in: &transaction)
    return .accepted
  }

  private static func retryDelay(_ job: JobSubmission, attempt: UInt32) -> Int64 {
    let initial = job.initialRetryDelayMilliseconds
    guard initial > 0 else { return 0 }
    let exponent = min(attempt - 1, 63)
    let cap = job.maximumRetryDelayMilliseconds
    guard initial <= cap >> exponent else { return cap }
    return initial << exponent
  }
}

extension RaftStorage {
  private static func job(_ id: UUID, in view: borrowing Tree.ReadSnapshot) async throws -> StoredJob? {
    let key = id.uuidString
    guard let record = try await view.value(for: JobPartition.submission.rawValue, sortKey: key) else { return nil }
    guard case .job(.submission(let submission)) = record,
      case .job(.state(let attempts, let state)) = try await view.value(
        for: JobPartition.jobState.rawValue, sortKey: key)
    else { throw RaftServiceError.invalidState }
    return StoredJob(submission: submission, attempts: attempts, state: state)
  }

  func job(_ id: UUID) async throws -> StoredJob? {
    try await tree.withReadSnapshot { view in try await Self.job(id, in: view) }
  }

  func isQueued(_ id: UUID, attempts: UInt32, at time: UnixMilliseconds) async throws -> Bool {
    guard let row = try await tree.value(for: JobPartition.jobState.rawValue, sortKey: id.uuidString) else {
      return false
    }
    guard case .job(.state(let count, let state)) = row else { throw RaftServiceError.invalidState }
    guard case .queued(let eligibleAt) = state else { return false }
    return count == attempts && eligibleAt <= time
  }

  func leaseExpiry(for id: UUID, token: UInt64) async throws -> UnixMilliseconds? {
    guard
      case .job(.state(_, .running(let lease))) = try await tree.value(
        for: JobPartition.jobState.rawValue, sortKey: id.uuidString), lease.token == token
    else { return nil }
    return lease.expiresAt
  }

  func jobs(queue: String, after: UUID?, limit: Int) async throws -> [StoredJob] {
    let prefix = Self.component(queue)
    return try await tree.withReadSnapshot { view in
      let page = try await view.scan(
        partition: JobPartition.queueJob.rawValue, range: nil,
        after: prefix + (after?.uuidString ?? ""), limit: limit, byteLimit: .max)
      var jobs: [StoredJob] = []
      for entry in page.entries {
        guard entry.sortKey.hasPrefix(prefix) else { break }
        guard case .job(.id(let id)) = entry.value, let job = try await Self.job(id, in: view)
        else { throw RaftServiceError.invalidState }
        jobs.append(job)
      }
      return jobs
    }
  }

  func attempts(for id: UUID) async throws -> [JobAttempt] {
    let prefix = id.uuidString
    return try await tree.withReadSnapshot { view in
      let page = try await view.scan(
        partition: JobPartition.jobAttempt.rawValue, range: nil, after: prefix, limit: Int(Self.retainedAttempts),
        byteLimit: .max)
      var attempts: [JobAttempt] = []
      for entry in page.entries {
        guard entry.sortKey.hasPrefix(prefix) else { break }
        guard case .job(.attempt(let attempt)) = entry.value else { throw RaftServiceError.invalidState }
        attempts.append(attempt)
      }
      return attempts
    }
  }

  func nextReady(queue: String, name: String, version: UInt32) async throws -> StoredJob? {
    let prefix = Self.capability(queue: queue, name: name, version: version)
    return try await tree.withReadSnapshot { view in
      let page = try await view.scan(
        partition: JobPartition.jobReady.rawValue, range: nil, after: prefix, limit: 1, byteLimit: .max)
      guard let entry = page.entries.first, entry.sortKey.hasPrefix(prefix) else { return nil }
      guard case .job(.ready(let id, let date)) = entry.value, let job = try await Self.job(id, in: view),
        job.submission.queue == queue, job.submission.name == name, job.submission.version == version,
        job.state == .queued(eligibleAt: date)
      else { throw RaftServiceError.invalidState }
      return job
    }
  }

  func nextReadyDeadline(after time: UnixMilliseconds) async throws -> UnixMilliseconds? {
    try await tree.withReadSnapshot { view in
      let page = try await view.scan(
        partition: JobPartition.jobWake.rawValue, range: nil, after: Self.timeKey(time) + "~", limit: 1, byteLimit: .max
      )
      guard let entry = page.entries.first else { return nil }
      guard case .job(.ready(_, let date)) = entry.value else { throw RaftServiceError.invalidState }
      return date
    }
  }

  func expiringLeases(through time: UnixMilliseconds, limit: Int) async throws -> [JobExpiry] {
    try await tree.withReadSnapshot { view in
      let page = try await view.scan(
        partition: JobPartition.jobLease.rawValue, range: nil, after: nil, limit: limit, byteLimit: .max)
      var leases: [JobExpiry] = []
      for entry in page.entries {
        guard case .job(.expiry(let expiry)) = entry.value else { throw RaftServiceError.invalidState }
        guard expiry.expiresAt <= time else { break }
        leases.append(expiry)
      }
      return leases
    }
  }

  func nextLeaseDeadline() async throws -> UnixMilliseconds? {
    try await expiringLeases(through: .max, limit: 1).first?.expiresAt
  }

  func hasLeaseCapacity() async throws -> Bool {
    switch try await tree.value(for: JobPartition.jobCount.rawValue, sortKey: "leases") {
    case nil: return true
    case .job(.count(let active)) where active > 0: return active < Self.maximumConcurrentLeases
    default: throw RaftServiceError.invalidState
    }
  }
}
