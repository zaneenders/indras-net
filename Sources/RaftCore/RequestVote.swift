package enum RequestVote: Sendable {
  package struct Reply: Codable, Equatable, Sendable {
    package let granted: Bool
    package let term: Term

    package enum Action: Equatable, Sendable {
      case persist
      case sendAppendEntry(to: PeerId, args: AppendEntries.Args)
      case scheduleNext(delay: Duration)
    }

    package init(granted: Bool, term: Term) {
      self.granted = granted
      self.term = term
    }
  }

  package struct Args: Codable, Equatable, Sendable {
    package let term: Term
    package let candidateId: PeerId
    package let lastLogIndex: LogIndex
    package let lastLogTerm: Term

    package enum Action: Equatable, Sendable {
      case sendRequestVoteReply(to: PeerId, term: Term, voteGranted: Bool)
      case scheduleNext(delay: Duration)
      case persist
    }

    package init(term: Term, candidateId: PeerId, lastLogIndex: LogIndex, lastLogTerm: Term) {
      self.term = term
      self.candidateId = candidateId
      self.lastLogIndex = lastLogIndex
      self.lastLogTerm = lastLogTerm
    }
  }
}
