package struct NodeTiming: Sendable {
  package let heartbeatInterval: Duration
  package let electionTimeoutRange: Range<Int64>

  package static let `default` = NodeTiming(
    heartbeatIntervalMs: 50,
    electionTimeoutMinMs: 150,
    electionTimeoutMaxMs: 300
  )

  package init(heartbeatIntervalMs: Int64, electionTimeoutMinMs: Int64, electionTimeoutMaxMs: Int64) {
    heartbeatInterval = .milliseconds(heartbeatIntervalMs)
    electionTimeoutRange = electionTimeoutMinMs..<electionTimeoutMaxMs
  }
}
