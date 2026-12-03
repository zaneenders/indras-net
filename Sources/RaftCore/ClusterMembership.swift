package import Foundation
package import OrderedCollections

package struct MembershipIntent: Codable, Equatable, Sendable {
  package let id: UUID
  package let digest: Data
  package let oldVoters: OrderedSet<PeerId>
  package let targetVoters: OrderedSet<PeerId>
  package let catchUpDeadline: Int64

  package init(
    id: UUID, digest: Data, oldVoters: OrderedSet<PeerId>, targetVoters: OrderedSet<PeerId>, catchUpDeadline: Int64
  ) {
    self.id = id
    self.digest = digest
    self.oldVoters = OrderedSet(oldVoters.sorted())
    self.targetVoters = OrderedSet(targetVoters.sorted())
    self.catchUpDeadline = catchUpDeadline
  }
}

package enum MembershipOperation: Codable, Equatable, Sendable {
  case catchingUp(MembershipIntent)
  case joint(MembershipIntent)
  case completed(MembershipIntent)
  case timedOut(MembershipIntent)

  package var intent: MembershipIntent {
    switch self {
    case .catchingUp(let intent), .joint(let intent), .completed(let intent), .timedOut(let intent): intent
    }
  }

  package var pending: Bool {
    switch self {
    case .catchingUp, .joint: true
    case .completed, .timedOut: false
    }
  }
}

/// A stable configuration, or the joint old/new configuration from Raft §6.
/// Readers replicate the log but never campaign or count toward this configuration's quorums.
/// They may grant votes to candidates whose newer configuration has promoted them.
package struct ClusterMembership: Codable, Equatable, Sendable {
  package let voters: OrderedSet<PeerId>
  package let oldVoters: OrderedSet<PeerId>?
  package let readers: OrderedSet<PeerId>
  package private(set) var retiredVoters: OrderedSet<PeerId>
  package let operation: MembershipOperation?

  package init(
    voters: OrderedSet<PeerId>, oldVoters: OrderedSet<PeerId>?,
    readers: OrderedSet<PeerId>, retiredVoters: OrderedSet<PeerId>, operation: MembershipOperation?
  ) {
    self.voters = OrderedSet(voters.sorted())
    self.oldVoters = oldVoters.map { OrderedSet($0.sorted()) }
    self.readers = OrderedSet(readers.sorted())
    self.retiredVoters = OrderedSet(retiredVoters.sorted())
    self.operation = operation
  }

  private enum CodingKeys: String, CodingKey { case voters, oldVoters, readers, retiredVoters, operation }

  package init(from decoder: any Decoder) throws {
    let values = try decoder.container(keyedBy: CodingKeys.self)
    let voters = try values.decode([PeerId].self, forKey: .voters)
    let oldVoters = try values.decodeIfPresent([PeerId].self, forKey: .oldVoters)
    let readers = try values.decode([PeerId].self, forKey: .readers)
    let retiredVoters = try values.decode([PeerId].self, forKey: .retiredVoters)
    guard Set(voters).count == voters.count, Set(readers).count == readers.count,
      oldVoters.map({ Set($0).count == $0.count }) ?? true, Set(retiredVoters).count == retiredVoters.count
    else { throw StateValidationError.invalidState }
    self.init(
      voters: OrderedSet(voters), oldVoters: oldVoters.map(OrderedSet.init), readers: OrderedSet(readers),
      retiredVoters: OrderedSet(retiredVoters),
      operation: try values.decodeIfPresent(MembershipOperation.self, forKey: .operation))
    try validate()
  }

  package var allVoters: OrderedSet<PeerId> { (oldVoters ?? []).union(voters) }
  package var members: OrderedSet<PeerId> { allVoters.union(readers) }
  package var isJoint: Bool { oldVoters != nil }

  /// Log entries carry new retirements. Snapshot boundaries carry the complete set.
  package func includingRetirements(_ previous: OrderedSet<PeerId>) -> Self {
    guard !previous.isEmpty else { return self }
    var result = self
    result.retiredVoters =
      retiredVoters.isSubset(of: previous) ? previous : OrderedSet(previous.union(retiredVoters).sorted())
    return result
  }

  package var finalized: Self? {
    finalLogConfiguration?.includingRetirements(retiredVoters)
  }

  package var snapshotConfiguration: Self {
    var result = self
    if case .completed(let intent) = operation {
      result.retiredVoters = OrderedSet(intent.oldVoters.subtracting(voters).sorted())
    } else {
      result.retiredVoters = []
    }
    return result
  }

  package var finalLogConfiguration: Self? {
    guard let oldVoters else { return nil }
    return Self(
      voters: voters, oldVoters: nil, readers: readers, retiredVoters: oldVoters.subtracting(voters),
      operation: operation.map { .completed($0.intent) })
  }

  package var jointAfterCatchUp: Self? {
    guard case .catchingUp(let intent) = operation else { return nil }
    return Self(
      voters: intent.targetVoters, oldVoters: voters, readers: readers.subtracting(intent.targetVoters),
      retiredVoters: retiredVoters, operation: .joint(intent))
  }

  package func hasQuorum(_ acknowledgements: Set<PeerId>) -> Bool {
    func majority(_ voters: OrderedSet<PeerId>) -> Bool {
      voters.filter { acknowledgements.contains($0) }.count > voters.count / 2
    }
    return majority(voters) && (oldVoters.map(majority) ?? true)
  }

  package func validate() throws {
    let knownPeers = members.union(retiredVoters)
    guard !voters.isEmpty, oldVoters?.isEmpty != true,
      oldVoters == nil || oldVoters != voters,
      readers.isDisjoint(with: allVoters), retiredVoters.isDisjoint(with: members), members.count <= 1_024,
      knownPeers.allSatisfy({
        (1...512).contains($0.utf8.count) && $0.utf8.allSatisfy { (33...126).contains($0) }
      })
    else { throw StateValidationError.invalidState }
    if let operation {
      let intent = operation.intent
      guard intent.digest.count == 32, !intent.targetVoters.isEmpty, !intent.oldVoters.isEmpty,
        intent.oldVoters.union(intent.targetVoters).isSubset(of: knownPeers)
      else { throw StateValidationError.invalidState }
      switch operation {
      case .catchingUp, .timedOut:
        guard !isJoint, voters == intent.oldVoters, !intent.targetVoters.subtracting(voters).isEmpty,
          intent.targetVoters.subtracting(voters).isSubset(of: readers)
        else { throw StateValidationError.invalidState }
      case .joint:
        guard oldVoters == intent.oldVoters, voters == intent.targetVoters else {
          throw StateValidationError.invalidState
        }
      case .completed:
        guard !isJoint, voters == intent.targetVoters else { throw StateValidationError.invalidState }
      }
    }
  }

  package var encodedLength: Int {
    let intentLength =
      operation.map { operation in
        72 + operation.intent.oldVoters.reduce(0) { $0 + 4 + $1.utf8.count }
          + operation.intent.targetVoters.reduce(0) { $0 + 4 + $1.utf8.count }
      } ?? 0
    return intentLength + 13 + voters.reduce(0) { $0 + 4 + $1.utf8.count }
      + readers.reduce(0) { $0 + 4 + $1.utf8.count }
      + (oldVoters.map { 4 + $0.reduce(0) { $0 + 4 + $1.utf8.count } } ?? 0)
      + retiredVoters.reduce(0) { $0 + 4 + $1.utf8.count }
  }
}

package enum MembershipChangeError: Error, Equatable {
  case notLeader
  case changeInProgress
  case invalidConfiguration
}
