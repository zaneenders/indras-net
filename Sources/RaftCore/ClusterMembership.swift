import Foundation
public import OrderedCollections

/// A stable configuration, or the joint old/new configuration from Raft §6.
/// Readers replicate the log but never campaign or count toward this configuration's quorums.
/// They may grant votes to candidates whose newer configuration has promoted them.
public struct ClusterMembership: Codable, Equatable, Sendable {
  public let voters: OrderedSet<PeerId>
  public let oldVoters: OrderedSet<PeerId>?
  public let readers: OrderedSet<PeerId>
  public let retiredVoters: OrderedSet<PeerId>

  public init(
    voters: OrderedSet<PeerId>, oldVoters: OrderedSet<PeerId>?,
    readers: OrderedSet<PeerId>, retiredVoters: OrderedSet<PeerId>
  ) {
    self.voters = OrderedSet(voters.sorted())
    self.oldVoters = oldVoters.map { OrderedSet($0.sorted()) }
    self.readers = OrderedSet(readers.sorted())
    self.retiredVoters = OrderedSet(retiredVoters.sorted())
  }

  private enum CodingKeys: String, CodingKey { case voters, oldVoters, readers, retiredVoters }

  public init(from decoder: any Decoder) throws {
    let values = try decoder.container(keyedBy: CodingKeys.self)
    let voters = try values.decode([PeerId].self, forKey: .voters)
    let oldVoters = try values.decodeIfPresent([PeerId].self, forKey: .oldVoters)
    let readers = try values.decode([PeerId].self, forKey: .readers)
    let retiredVoters = try values.decodeIfPresent([PeerId].self, forKey: .retiredVoters) ?? []
    guard Set(voters).count == voters.count, Set(readers).count == readers.count,
      oldVoters.map({ Set($0).count == $0.count }) ?? true, Set(retiredVoters).count == retiredVoters.count
    else { throw StateValidationError.invalidState }
    self.init(
      voters: OrderedSet(voters), oldVoters: oldVoters.map(OrderedSet.init), readers: OrderedSet(readers),
      retiredVoters: OrderedSet(retiredVoters))
    try validate()
  }

  public var allVoters: OrderedSet<PeerId> { (oldVoters ?? []).union(voters) }
  public var members: OrderedSet<PeerId> { allVoters.union(readers) }
  public var isJoint: Bool { oldVoters != nil }

  var finalized: Self? {
    guard let oldVoters else { return nil }
    return Self(
      voters: voters, oldVoters: nil, readers: readers, retiredVoters: retiredVoters.union(oldVoters.subtracting(voters)))
  }

  public func hasQuorum(_ acknowledgements: Set<PeerId>) -> Bool {
    func majority(_ voters: OrderedSet<PeerId>) -> Bool {
      voters.filter { acknowledgements.contains($0) }.count > voters.count / 2
    }
    return majority(voters) && (oldVoters.map(majority) ?? true)
  }

  public func validate() throws {
    let knownPeers = members.union(retiredVoters)
    guard !voters.isEmpty, oldVoters?.isEmpty != true,
      oldVoters == nil || oldVoters != voters,
      readers.isDisjoint(with: allVoters), retiredVoters.isDisjoint(with: members), knownPeers.count <= 1_024,
      knownPeers.allSatisfy({
        (1...512).contains($0.utf8.count) && $0.utf8.allSatisfy { (33...126).contains($0) }
      })
    else { throw StateValidationError.invalidState }
  }

  public var encodedLength: Int {
    13 + voters.reduce(0) { $0 + 4 + $1.utf8.count }
      + readers.reduce(0) { $0 + 4 + $1.utf8.count }
      + (oldVoters.map { 4 + $0.reduce(0) { $0 + 4 + $1.utf8.count } } ?? 0)
      + retiredVoters.reduce(0) { $0 + 4 + $1.utf8.count }
  }
}

public enum MembershipChangeError: Error, Equatable {
  case notLeader
  case changeInProgress
  case invalidConfiguration
  case readerNotCaughtUp(PeerId)
}
