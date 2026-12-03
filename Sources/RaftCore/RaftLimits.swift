/// Size budget used by the current Raft replication and snapshot format.
package enum RaftLimits: Sendable {
  package static let maximumPayloadLength: UInt32 = UInt32(UInt16.max)
}
