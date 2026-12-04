import Crypto
import OrderedCollections
import RaftCore

enum ReplicationLimits {
  static let maximumPayloadBytes = 1_024 * 1_024
  static let maximumEntries = 512

  static func availableEntryBytes(for leaders: some Sequence<PeerId>) -> Int {
    maximumPayloadBytes - 48 - (leaders.lazy.map { $0.utf8.count }.max() ?? 0)
  }

  // Logical payload accounting. TCPActorSystem enforces the size of the final encoded frame.
  static func entryBytes(_ entry: LogEntry) -> Int {
    let bytes = 14 + entry.command.count + (entry.request.map { 12 + $0.client.utf8.count } ?? 0)
    guard let membership = entry.membership else { return bytes }
    func peerBytes(_ peers: OrderedSet<PeerId>) -> Int {
      peers.reduce(0) { $0 + 4 + $1.utf8.count }
    }
    let intentBytes = membership.operation.map {
      72 + peerBytes($0.intent.oldVoters) + peerBytes($0.intent.targetVoters)
    }
    return bytes + 13 + peerBytes(membership.voters) + peerBytes(membership.readers)
      + peerBytes(membership.retiredVoters) + (membership.oldVoters.map { 4 + peerBytes($0) } ?? 0) + (intentBytes ?? 0)
  }

  static func supports(_ membership: ClusterMembership) -> Bool {
    if let operation = membership.operation, operation.intent.digest.count != SHA256.byteCount { return false }
    let members = membership.members
    return members.count <= 1_024
      && members.union(membership.retiredVoters).allSatisfy {
        (1...512).contains($0.utf8.count) && $0.utf8.allSatisfy { (33...126).contains($0) }
      }
  }

  static func validateStoredEntry(_ entry: LogEntry, availableBytes: Int) throws {
    guard entryBytes(entry) <= availableBytes, entry.membership.map(supports) != false
    else { throw RaftServiceError.invalidState }
  }
}
