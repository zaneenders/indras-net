import DequeModule
package import Foundation
import OrderedCollections
import RaftCore

package struct RaftDiagnosticsPage: Codable, Equatable, Sendable {
  package let term: UInt64
  package let role: String
  package let leader: String?
  package let inbound: RaftHeartbeatSummary
  package let outbound: RaftHeartbeatSummary
  package let events: [RaftDiagnosticEvent]
  package let before: UInt64
  package let olderBefore: UInt64?
  package let discarded: UInt64
}

package struct RaftHeartbeatSummary: Codable, Equatable, Sendable {
  package let succeeded: UInt64
  package let rejected: UInt64
  package let noReply: UInt64
  package let lastSuccessMillisecondsAgo: Int64?
}

package struct RaftDiagnosticEvent: Codable, Equatable, Sendable {
  package let sequence: UInt64
  package let timestamp: Date
  package let term: UInt64
  package let message: String
  package let peer: String?
}

struct RaftDiagnostics: Sendable {
  struct Leadership: Equatable, Sendable {
    let term: Term
    let role: Role
    let leader: PeerId?

    init(_ instance: borrowing Instance) {
      term = instance.currentTerm
      role = instance.role
      leader = instance.leaderId
    }
  }

  struct Heartbeats: Sendable {
    private var succeeded: UInt64 = 0
    private var rejected: UInt64 = 0
    private var noReply: UInt64 = 0
    private var lastSuccess: ContinuousClock.Instant?

    mutating func record(_ reply: AppendEntries.Reply?) {
      switch reply?.success {
      case true?:
        succeeded &+= 1
        lastSuccess = .now
      case false?: rejected &+= 1
      case nil: noReply &+= 1
      }
    }

    func summary(at now: ContinuousClock.Instant) -> RaftHeartbeatSummary {
      let age = lastSuccess.map {
        let elapsed = $0.duration(to: now).components
        return elapsed.seconds * 1_000 + elapsed.attoseconds / 1_000_000_000_000_000
      }
      return RaftHeartbeatSummary(
        succeeded: succeeded, rejected: rejected, noReply: noReply, lastSuccessMillisecondsAgo: age)
    }
  }

  private static let capacity = 256
  private static let pageSize = 8
  private var events: Deque<RaftDiagnosticEvent> = []
  private var sequence: UInt64 = 0
  var inbound = Heartbeats()
  var outbound = Heartbeats()

  mutating func record(_ message: String, term: Term, peer: PeerId?) {
    sequence += 1
    if events.count == Self.capacity { events.removeFirst() }
    events.append(RaftDiagnosticEvent(sequence: sequence, timestamp: .now, term: term, message: message, peer: peer))
  }

  mutating func transition(
    from previous: Leadership, to next: Leadership, cause: String, peer: PeerId?
  ) {
    guard previous != next else { return }
    var message = cause
    if previous.term != next.term { message += " · term \(previous.term) → \(next.term)" }
    if previous.role != next.role { message += " · \(previous.role) → \(next.role)" }
    if previous.leader != next.leader {
      message += next.leader == nil ? " · leader cleared" : " · leader changed"
    }
    record(message, term: next.term, peer: peer)
  }

  static func ballot(_ instance: borrowing Instance) -> String {
    let membership = instance.membership
    let votes = instance.votes
    let granted = membership.voters.count { votes[$0] == true }
    let needed = membership.voters.count / 2 + 1
    var text = "votes granted \(granted), required \(needed)"
    if let previous = membership.oldVoters {
      let granted = previous.count { votes[$0] == true }
      text += " · previous config \(granted) granted, \(previous.count / 2 + 1) needed"
    }
    return text
  }

  mutating func applied(_ membership: ClusterMembership, index: LogIndex, term: Term) {
    let joint = membership.oldVoters.map { " · joint with \($0.count) previous" } ?? ""
    record(
      "Membership #\(index) · \(membership.voters.count) voters · \(membership.readers.count) learners\(joint)",
      term: term, peer: nil)
  }

  func page(before: UInt64?, state: Leadership) -> RaftDiagnosticsPage {
    let boundary = min(before ?? sequence + 1, sequence + 1)
    let eligible = events.reversed().drop(while: { $0.sequence >= boundary })
    let page = Array(eligible.prefix(Self.pageSize))
    let now = ContinuousClock.now
    return RaftDiagnosticsPage(
      term: state.term, role: String(describing: state.role), leader: state.leader,
      inbound: inbound.summary(at: now), outbound: outbound.summary(at: now), events: page, before: boundary,
      olderBefore: eligible.count > page.count ? page.last?.sequence : nil,
      discarded: sequence - UInt64(events.count))
  }
}
