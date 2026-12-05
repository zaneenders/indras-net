import Foundation
package import IndraRaft
package import IndraRuntime

package struct RolloutHealth: Codable, Sendable {
  package struct BuildCount: Codable, Sendable {
    package let build: BuildIdentity?
    package var runningNodes: Int
    package var suspectNodes: Int
    package var unavailableNodes: Int
  }

  package struct RaftGroup: Codable, Sendable {
    package let store: RaftStoreIdentity
    package let leaderID: String?
    package let leaderName: String?
    package let conflictingLeaders: Bool
    package let leaderCommitIndex: UInt64?
    package let voters: Int?
    package let caughtUpVoters: Int?
  }

  package let builds: [BuildCount]
  // nil means the query failed; an empty array means no replicas reported.
  package let raft: [RaftGroup]?

  static func collect(status: NodeStatus, groups: [MonitorRaftGroup]?) -> Self {
    var counts: [BuildIdentity?: BuildCount] = [:]
    var seen: Set<UUID> = []
    let nodes: [(NodeIdentity, Member.State)] = [(status.node, .alive)] + status.members.map { ($0.node, $0.state) }
    for (node, state) in nodes {
      guard seen.insert(node.id).inserted else { continue }
      let build = node.build
      var count = counts[build] ?? BuildCount(build: build, runningNodes: 0, suspectNodes: 0, unavailableNodes: 0)
      switch state {
      case .alive: count.runningNodes += 1
      case .suspect: count.suspectNodes += 1
      case .unreachable, .dead: count.unavailableNodes += 1
      }
      counts[build] = count
    }
    return Self(
      builds: counts.values.sorted {
        ($0.build?.commit ?? "~", $0.build?.summary ?? "~") < ($1.build?.commit ?? "~", $1.build?.summary ?? "~")
      }, raft: groups?.map(\.rollout))
  }
}

package struct MonitorReport: Encodable, Sendable {
  package let telemetry: MonitorSnapshot
  package let rollout: RolloutHealth

  private enum CodingKeys: CodingKey { case rollout }

  package func encode(to encoder: any Encoder) throws {
    try telemetry.encode(to: encoder)
    var fields = encoder.container(keyedBy: CodingKeys.self)
    try fields.encode(rollout, forKey: .rollout)
  }

  package static func read(socket: String) async throws -> Self {
    async let reports = try? NodeControl.query(
      RaftStatus.serviceName, returning: RaftStatus.self, socket: socket, timeout: .seconds(3))
    guard case .monitor(let snapshot) = try await NodeControl.request(.monitor, socket: socket, timeout: .seconds(65))
    else { throw IndraError("Expected a monitor snapshot") }
    let groups = await reports.map { MonitorRaftGroup.collect(reports: $0, status: snapshot.status) }
    return Self(telemetry: snapshot, rollout: .collect(status: snapshot.status, groups: groups))
  }
}
