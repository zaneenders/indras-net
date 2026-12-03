package enum AppendEntries: Sendable {
  package struct CompactedPrefix: Codable, Equatable, Sendable {
    package let index: LogIndex
    package let term: Term

    package init(index: LogIndex, term: Term) {
      self.index = index
      self.term = term
    }
  }

  package struct Reply: Codable, Equatable, Sendable {
    package let term: Term
    package let success: Bool
    package let rpcId: UInt64
    package let compactedPrefix: CompactedPrefix?

    package enum Action: Equatable, Sendable {
      case scheduleNext(delay: Duration)
      case sendAppendEntry(to: PeerId, args: Args)
      case apply(entry: LogEntry, atIndex: LogIndex)
      case persist
    }

    package init(term: Term, success: Bool, rpcId: UInt64, compactedPrefix: CompactedPrefix?) {
      self.term = term
      self.success = success
      self.rpcId = rpcId
      self.compactedPrefix = compactedPrefix
    }
  }

  package struct Args: Codable, Equatable, Sendable {
    package let term: Term
    package let leaderId: PeerId
    package let prevLogIndex: LogIndex
    package let prevLogTerm: Term
    package let entries: [LogEntry]
    package let leaderCommit: LogIndex
    package let rpcId: UInt64
    package let traceHeaders: [String: String]

    package enum Action: Equatable, Sendable {
      case sendAppendEntriesReply(
        to: PeerId, term: Term, success: Bool, compactedPrefix: CompactedPrefix?)
      case scheduleNext(delay: Duration)
      case apply(entry: LogEntry, atIndex: LogIndex)
      case persist
    }

    package init(
      term: Term,
      leaderId: PeerId,
      prevLogIndex: LogIndex,
      prevLogTerm: Term,
      entries: [LogEntry],
      leaderCommit: LogIndex,
      rpcId: UInt64,
      traceHeaders: [String: String]
    ) {
      self.term = term
      self.leaderId = leaderId
      self.prevLogIndex = prevLogIndex
      self.prevLogTerm = prevLogTerm
      self.entries = entries
      self.leaderCommit = leaderCommit
      self.traceHeaders = traceHeaders
      self.rpcId = rpcId
    }

    package static func basePayloadLength(leaderId: PeerId) -> Int {
      48 + leaderId.utf8.count
    }

    package func withRPCId(_ rpcId: UInt64, traceHeaders: [String: String]) -> Self {
      Self(
        term: term, leaderId: leaderId, prevLogIndex: prevLogIndex, prevLogTerm: prevLogTerm,
        entries: entries, leaderCommit: leaderCommit, rpcId: rpcId, traceHeaders: traceHeaders)
    }

    package var replicatedThrough: LogIndex {
      prevLogIndex + LogIndex(entries.count)
    }
  }
}
