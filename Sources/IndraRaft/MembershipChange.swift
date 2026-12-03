import Crypto
package import Foundation
import OrderedCollections
import RaftCore
package import TCPActorSystem

package enum MembershipChange: Codable, Sendable {
  case add(UUID)
  case drop([UUID])
  case replace(old: UUID, new: UUID)

  func digest(store: String) -> Data {
    // NUL cannot occur in a UUID. Sorting makes a drop independent of argument order.
    let fields: [String]
    switch self {
    case .add(let id): fields = ["add", id.uuidString]
    case .drop(let ids): fields = ["drop"] + ids.map(\.uuidString).sorted()
    case .replace(let old, let new): fields = ["replace", old.uuidString, new.uuidString]
    }
    let bytes = (["membership", store] + fields).joined(separator: "\0").utf8
    return Data(SHA256.hash(data: Data(bytes)))
  }

  func target(in current: ClusterMembership) throws -> (voters: OrderedSet<PeerId>, readers: OrderedSet<PeerId>) {
    var voters = current.voters
    var readers = current.readers
    switch self {
    case .add(let id):
      guard !current.retiredVoters.contains(id.uuidString), voters.append(id.uuidString).inserted
      else { throw StoreMembershipError.invalidConfiguration }
      readers.remove(id.uuidString)
    case .drop(let ids):
      let peers = OrderedSet(ids.map(\.uuidString))
      guard !peers.isEmpty, peers.count == ids.count, peers.isSubset(of: current.members) else {
        throw StoreMembershipError.invalidConfiguration
      }
      voters.subtract(peers)
      readers.subtract(peers)
    case .replace(let old, let new):
      guard old != new, voters.remove(old.uuidString) != nil, !current.retiredVoters.contains(new.uuidString),
        voters.append(new.uuidString).inserted
      else { throw StoreMembershipError.invalidConfiguration }
      readers.remove(new.uuidString)
    }
    guard !voters.isEmpty else { throw StoreMembershipError.invalidConfiguration }
    return (voters, readers)
  }
}

package enum StoreMembershipError: String, CodableRPCError, CustomStringConvertible {
  case invalidConfiguration =
    "Invalid membership change. Specify current members to drop and a fresh UUID or learner to add, retaining at least one voter."
  case changeInProgress = "Another store membership change is in progress"
  case timedOut = "The learner did not catch up before its deadline. It remains a learner."
  case pending = "The membership change is still pending. Retry with the same request ID."

  package var description: String { rawValue }
}
