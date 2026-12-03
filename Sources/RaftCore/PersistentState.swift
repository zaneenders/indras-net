import Foundation
import OrderedCollections

package struct PersistentState: Codable, Equatable, Sendable {
  package let currentTerm: Term
  package let votedFor: PeerId?
  package let log: [LogEntry]
  package let commitIndex: LogIndex
  package let logBaseIndex: LogIndex
  package let snapshot: RaftSnapshot?
  package let initialMembership: ClusterMembership?

  package init(
    currentTerm: Term, votedFor: PeerId?, log: [LogEntry], commitIndex: LogIndex,
    logBaseIndex: LogIndex, snapshot: RaftSnapshot?, initialMembership: ClusterMembership?
  ) {
    self.currentTerm = currentTerm
    self.votedFor = votedFor
    self.log = log
    self.commitIndex = commitIndex
    self.logBaseIndex = logBaseIndex
    self.snapshot = snapshot
    self.initialMembership = initialMembership
  }

  private enum CodingKeys: String, CodingKey {
    case currentTerm, votedFor, log, commitIndex, logBaseIndex, snapshot, initialMembership
  }

  package init(from decoder: any Decoder) throws {
    let container = try decoder.container(keyedBy: CodingKeys.self)
    currentTerm = try container.decode(Term.self, forKey: .currentTerm)
    votedFor = try container.decodeIfPresent(PeerId.self, forKey: .votedFor)
    log = try container.decode([LogEntry].self, forKey: .log)
    commitIndex = try container.decodeIfPresent(LogIndex.self, forKey: .commitIndex) ?? 0
    logBaseIndex = try container.decodeIfPresent(LogIndex.self, forKey: .logBaseIndex) ?? 0
    snapshot = try container.decodeIfPresent(RaftSnapshot.self, forKey: .snapshot)
    initialMembership = try container.decodeIfPresent(ClusterMembership.self, forKey: .initialMembership)
  }
}

extension PersistentState {
  /// Storage may reuse an unchanged snapshot from a previously validated state.
  package func validate(node: PeerId, previouslyValidatedSnapshot: RaftSnapshot?) throws {
    try initialMembership?.validate()
    guard initialMembership?.isJoint != true else { throw StateValidationError.invalidState }
    guard !log.isEmpty, logBaseIndex < LogIndex.max - LogIndex(log.count),
      logBaseIndex <= commitIndex, commitIndex <= logBaseIndex + LogIndex(log.count - 1),
      votedFor == nil || (currentTerm > 0 && votedFor?.isEmpty == false)
    else { throw StateValidationError.invalidState }
    if let snapshot {
      guard initialMembership == nil || snapshot.membership != nil else { throw StateValidationError.invalidState }
      if snapshot != previouslyValidatedSnapshot { try snapshot.validate() }
      guard snapshot.lastIncludedIndex >= logBaseIndex, snapshot.lastIncludedIndex <= commitIndex,
        log[Int(snapshot.lastIncludedIndex - logBaseIndex)].term == snapshot.lastIncludedTerm,
        snapshot.lastIncludedTerm <= currentTerm
      else { throw StateValidationError.invalidState }
    } else if logBaseIndex != 0 {
      throw StateValidationError.invalidState
    }
    let boundaryTerm = logBaseIndex == 0 ? 0 : log[0].term
    guard logBaseIndex == 0 || (boundaryTerm > 0 && boundaryTerm <= snapshot!.lastIncludedTerm) else {
      throw StateValidationError.invalidState
    }
    let boundary = log[0]
    guard boundary.term == boundaryTerm, boundary.command.isEmpty, boundary.request == nil, !boundary.isNoOp,
      logBaseIndex > 0 || boundary.membership == nil
    else {
      throw StateValidationError.invalidState
    }
    try boundary.membership?.validate()
    var configuration =
      boundary.membership
      ?? (snapshot?.lastIncludedIndex == logBaseIndex ? snapshot?.membership : nil)
      ?? initialMembership
    var configurationIndex = logBaseIndex
    var previousTerm = boundaryTerm
    for (offset, entry) in log.enumerated().dropFirst() {
      guard entry.term > 0, entry.term >= previousTerm, entry.term <= currentTerm,
        AppendEntries.Args.basePayloadLength(leaderId: node) + entry.encodedLength
          <= Int(RaftLimits.maximumPayloadLength)
      else { throw StateValidationError.invalidState }
      if let membership = entry.membership {
        try membership.validate()
        guard entry.command.isEmpty, entry.request == nil, !entry.isNoOp,
          let previous = configuration
        else { throw StateValidationError.invalidState }
        if case .catchingUp(let pending) = previous.operation {
          guard configurationIndex <= commitIndex else { throw StateValidationError.invalidState }
          switch membership.operation {
          case .joint(pending) where membership == previous.jointAfterCatchUp: break
          case .timedOut(pending) where membership.readers == previous.readers: break
          default: throw StateValidationError.invalidState
          }
        } else if !previous.isJoint, let operation = membership.operation {
          guard operation.intent.oldVoters == previous.voters,
            operation.intent.id != previous.operation?.intent.id
          else { throw StateValidationError.invalidState }
          if case .timedOut = operation { throw StateValidationError.invalidState }
        }
        if let oldVoters = membership.oldVoters {
          guard !previous.isJoint, oldVoters == previous.voters,
            membership.voters.subtracting(previous.voters).isSubset(of: previous.readers),
            membership.retiredVoters == previous.retiredVoters
          else { throw StateValidationError.invalidState }
        } else if let finalized = previous.finalized {
          guard membership == finalized, configurationIndex <= commitIndex else {
            throw StateValidationError.invalidState
          }
        } else {
          guard membership.voters == previous.voters, membership.retiredVoters == previous.retiredVoters else {
            throw StateValidationError.invalidState
          }
        }
        configuration = membership
        configurationIndex = logBaseIndex + LogIndex(offset)
      }
      if let snapshot, logBaseIndex + LogIndex(offset) == snapshot.lastIncludedIndex,
        let snapshotMembership = snapshot.membership, snapshotMembership != configuration
      {
        throw StateValidationError.invalidState
      }
      previousTerm = entry.term
    }
    if let snapshot, snapshot.lastIncludedIndex == logBaseIndex,
      let snapshotMembership = snapshot.membership, boundary.membership != nil,
      snapshotMembership != boundary.membership
    {
      throw StateValidationError.invalidState
    }
  }
}
