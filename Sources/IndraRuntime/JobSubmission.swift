package import Foundation

package typealias UnixMilliseconds = Int64

package struct JobStageTimeout: Codable, Equatable, Sendable {
  package let stage: UInt8
  package let milliseconds: Int64

  package init(stage: UInt8, milliseconds: Int64) {
    self.stage = stage
    self.milliseconds = milliseconds
  }
}

package enum StoredJobAttemptPolicy: Codable, Equatable, Sendable {
  case fixedTimeout(milliseconds: Int64)
  case whileProgressing(startWithin: Int64, stallAfter: [JobStageTimeout])

  package init<Stage: JobStage>(_ policy: JobAttemptPolicy<Stage>) throws {
    switch policy {
    case .fixedTimeout(let duration):
      self = try .fixedTimeout(milliseconds: Self.timeoutMilliseconds(duration))
    case .whileProgressing(let startWithin, let stallAfter):
      let stageCountLimit = Int(UInt8.max) + 1
      let stages = Stage.allCases.prefix(stageCountLimit + 1)
      guard !stages.isEmpty, stages.count <= stageCountLimit, stages.count == stallAfter.count else {
        throw IndraError("A progressing job requires one stall timeout for each stage")
      }
      let timeouts = try stages.map { stage in
        guard let duration = stallAfter[stage] else { throw IndraError("Missing job stage timeout") }
        return try JobStageTimeout(stage: stage.rawValue, milliseconds: Self.timeoutMilliseconds(duration))
      }.sorted { $0.stage < $1.stage }
      self = try .whileProgressing(startWithin: Self.timeoutMilliseconds(startWithin), stallAfter: timeouts)
      guard isValid else { throw IndraError("Job stages must have unique raw values") }
    }
  }

  package var isValid: Bool {
    switch self {
    case .fixedTimeout(let milliseconds):
      return milliseconds > 0
    case .whileProgressing(let startWithin, let stallAfter):
      guard startWithin > 0, (1...(Int(UInt8.max) + 1)).contains(stallAfter.count) else { return false }
      var previous: UInt8?
      for entry in stallAfter {
        guard entry.milliseconds > 0 else { return false }
        if let previous, entry.stage <= previous { return false }
        previous = entry.stage
      }
      return true
    }
  }

  package var initialMilliseconds: Int64 {
    switch self {
    case .fixedTimeout(let milliseconds): milliseconds
    case .whileProgressing(let startWithin, _): startWithin
    }
  }

  package func stallMilliseconds(for stage: UInt8) -> Int64? {
    guard case .whileProgressing(_, let stallAfter) = self else { return nil }
    return stallAfter.first { $0.stage == stage }?.milliseconds
  }

  private static func timeoutMilliseconds(_ duration: Duration) throws -> Int64 {
    let milliseconds = try roundedUpMilliseconds(duration)
    guard milliseconds > 0, duration == .milliseconds(milliseconds) else {
      throw IndraError("Attempt timeouts must be positive whole milliseconds")
    }
    return milliseconds
  }
}

private func roundedUpMilliseconds(_ duration: Duration) throws -> Int64 {
  let parts = duration.components
  let (whole, overflow) = parts.seconds.multipliedReportingOverflow(by: 1_000)
  let fractional = (parts.attoseconds + 999_999_999_999_999) / 1_000_000_000_000_000
  let (result, carry) = whole.addingReportingOverflow(fractional)
  guard !overflow, !carry else { throw IndraError("Job duration exceeds the supported range") }
  return result
}

/// Persist this value with the request ID before sending to replay the exact input bytes and options.
public struct JobSubmission: Codable, Equatable, Sendable {
  package let id: UUID
  package let queue: String
  package let name: String
  package let version: UInt32
  package let input: Data
  package let notBefore: Int64
  package let maximumAttempts: UInt32
  package let initialRetryDelayMilliseconds: Int64
  package let maximumRetryDelayMilliseconds: Int64
  package let attemptPolicy: StoredJobAttemptPolicy

  public init<Job: JobDefinition>(_ id: JobID<Job>, input: Job.Input, options: JobOptions) throws {
    guard let notBefore = Int64(exactly: (options.notBefore.timeIntervalSince1970 * 1_000).rounded(.up)),
      options.initialRetryDelay >= .zero, options.maximumRetryDelay >= options.initialRetryDelay,
      options.maximumAttempts > 0, !options.queue.isEmpty, !Job.name.isEmpty
    else { throw IndraError("Invalid job options") }
    let encoder = JSONEncoder()
    encoder.outputFormatting = [.sortedKeys, .withoutEscapingSlashes]
    self.init(
      id: id.rawValue, queue: options.queue, name: Job.name, version: Job.version,
      input: try encoder.encode(input), notBefore: notBefore, maximumAttempts: options.maximumAttempts,
      initialRetryDelayMilliseconds: try roundedUpMilliseconds(options.initialRetryDelay),
      maximumRetryDelayMilliseconds: try roundedUpMilliseconds(options.maximumRetryDelay),
      attemptPolicy: try StoredJobAttemptPolicy(Job.attemptPolicy))
  }

  package init(
    id: UUID, queue: String, name: String, version: UInt32, input: Data, notBefore: UnixMilliseconds,
    maximumAttempts: UInt32, initialRetryDelayMilliseconds: Int64, maximumRetryDelayMilliseconds: Int64,
    attemptPolicy: StoredJobAttemptPolicy
  ) {
    self.id = id
    self.queue = queue
    self.name = name
    self.version = version
    self.input = input
    self.notBefore = notBefore
    self.maximumAttempts = maximumAttempts
    self.initialRetryDelayMilliseconds = initialRetryDelayMilliseconds
    self.maximumRetryDelayMilliseconds = maximumRetryDelayMilliseconds
    self.attemptPolicy = attemptPolicy
  }
}
