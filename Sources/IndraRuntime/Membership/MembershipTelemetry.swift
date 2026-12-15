import DequeModule
import SWIM
package import SetuCore

package struct ProbeTotals: Codable, Sendable {
  package private(set) var ping: UInt64 = 0
  package private(set) var pingRequest: UInt64 = 0
  package private(set) var ack: UInt64 = 0
  package private(set) var nack: UInt64 = 0
  package private(set) var failures: UInt64 = 0

  package var messages: UInt64 { ping &+ pingRequest &+ ack &+ nack }

  mutating func record(_ kind: ProbeEvent.Kind) {
    switch kind {
    case .ping: ping &+= 1
    case .pingRequest: pingRequest &+= 1
    case .ack: ack &+= 1
    case .nack: nack &+= 1
    case .failure: failures &+= 1
    }
  }
}

package struct ProbeEvent: Codable, Sendable {
  package enum Direction: String, Codable, Sendable { case inbound, outbound }
  package enum Kind: String, Codable, Sendable { case ping, pingRequest, ack, nack, failure }
  package let id: UInt64
  package let uptimeSeconds: Double
  package let direction: Direction
  package let kind: Kind
  package let peer: PeerAddress
  package let target: PeerAddress?
  package let sequenceNumber: UInt32
  package let gossipMembers: Int
  package let roundTripMilliseconds: Double?
  package let error: String?
}

package struct MembershipChange: Codable, Sendable {
  package let uptimeSeconds: Double
  package let node: NodeIdentity
  package let previous: Member.State?
  package let current: Member.State
}

package struct MonitorSnapshot: Codable, Sendable {
  package let status: NodeStatus
  package let uptimeSeconds: Double
  package let protocolPeriod: UInt64
  package let localHealthMultiplier: Int
  package let probeIntervalMilliseconds: Int
  package let requestTimeoutMilliseconds: Int
  package let outbound: ProbeTotals
  package let inbound: ProbeTotals
  package let inFlight: Int
  package let events: [ProbeEvent]
  package let changes: [MembershipChange]
  package let transfers: TransferSnapshot
}

struct MembershipTelemetry: Sendable {
  let started = ContinuousClock.now
  private let capacity: Int
  private var nextID: UInt64 = 0
  private(set) var outbound = ProbeTotals()
  private(set) var inbound = ProbeTotals()
  private(set) var events: Deque<ProbeEvent> = []
  private(set) var changes: Deque<MembershipChange> = []
  var inFlight = 0

  init(capacity: Int) {
    precondition(capacity > 0)
    self.capacity = capacity
  }

  var uptimeSeconds: Double { started.duration(to: .now).secondsValue }

  mutating func record(
    direction: ProbeEvent.Direction, kind: ProbeEvent.Kind, peer: PeerAddress, target: PeerAddress?,
    sequenceNumber: UInt32, gossipMembers: Int, roundTripMilliseconds: Double?, error: String?
  ) {
    switch direction {
    case .outbound: outbound.record(kind)
    case .inbound: inbound.record(kind)
    }
    nextID &+= 1
    if events.count == capacity { events.removeFirst() }
    events.append(
      ProbeEvent(
        id: nextID, uptimeSeconds: uptimeSeconds, direction: direction, kind: kind, peer: peer, target: target,
        sequenceNumber: sequenceNumber, gossipMembers: gossipMembers,
        roundTripMilliseconds: roundTripMilliseconds, error: error.map { String($0.prefix(512)) }))
  }

  mutating func recordChange(node: NodeIdentity, previous: Member.State?, current: Member.State) {
    guard previous != current else { return }
    if changes.count == capacity { changes.removeFirst() }
    changes.append(
      MembershipChange(
        uptimeSeconds: uptimeSeconds, node: node, previous: previous, current: current))
  }
}

extension Member.State {
  init(_ status: SWIM.Status) {
    switch status {
    case .alive: self = .alive
    case .suspect: self = .suspect
    case .unreachable: self = .unreachable
    case .dead: self = .dead
    }
  }
}

extension Duration {
  var secondsValue: Double { Double(components.seconds) + Double(components.attoseconds) / 1e18 }
}
