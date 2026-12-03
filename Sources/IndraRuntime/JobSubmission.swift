package import Foundation

package typealias UnixMilliseconds = Int64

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
      initialRetryDelayMilliseconds: try Self.milliseconds(options.initialRetryDelay),
      maximumRetryDelayMilliseconds: try Self.milliseconds(options.maximumRetryDelay))
  }

  package init(
    id: UUID, queue: String, name: String, version: UInt32, input: Data, notBefore: UnixMilliseconds,
    maximumAttempts: UInt32, initialRetryDelayMilliseconds: Int64, maximumRetryDelayMilliseconds: Int64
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
  }

  private static func milliseconds(_ duration: Duration) throws -> Int64 {
    let parts = duration.components
    let (whole, overflow) = parts.seconds.multipliedReportingOverflow(by: 1_000)
    let fractional = (parts.attoseconds + 999_999_999_999_999) / 1_000_000_000_000_000
    let (result, carry) = whole.addingReportingOverflow(fractional)
    guard !overflow, !carry else { throw IndraError("Retry delay exceeds the supported range") }
    return result
  }
}
