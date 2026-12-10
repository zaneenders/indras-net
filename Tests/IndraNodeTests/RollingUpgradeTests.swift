import Foundation
import IndraMonitor
import Subprocess
import Testing
import _NIOFileSystem

@testable import IndraRaft
@testable import IndraRuntime

@Suite(.timeLimit(.minutes(2)))
struct RollingUpgradeTests {
  @Test func rollsFollowersThenLeaderWhileTheSurvivorsCommit() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
    let environment = ProcessInfo.processInfo.environment
    let baseline = environment["INDRA_UPGRADE_CURRENT"]
    let candidate = environment["INDRA_UPGRADE_TARGET"]
    let current = baseline.map { FilePath($0) } ?? executable
    let target = candidate.map { FilePath($0) } ?? executable
    let root = try await FileSystem.shared.createTemporaryDirectory(template: "/tmp/indra-upgrade-XXXXXXXX")
    do {
      let formats = try await preflight(current: current, target: target, root: root)
      if baseline != nil || candidate != nil {
        try #require(formats.current.build.commit != "unknown" && formats.target.build.commit != "unknown")
        try #require(
          formats.current.build.commit != formats.target.build.commit, "Supply binaries from distinct commits")
      }
      try await withThrowingTaskGroup(of: UUID.self) { processes in
        try await roll(current: current, target: target, formats: formats, root: root, processes: &processes)
        try await processes.waitForAll()
      }
    } catch {
      throw IndraError("\(error)\nDaemon logs retained at \(root)")
    }
    _ = try await FileSystem.shared.removeItem(at: root, strategy: .sequential, recursively: true)
  }

  private func roll(
    current: FilePath, target: FilePath, formats: UpgradePreflight, root: FilePath,
    processes: inout ThrowingTaskGroup<UUID, any Error>
  ) async throws {
    let store = UUID()
    var voters: [RunningVoter] = []
    defer { for voter in voters { voter.stop.finish() } }

    for (name, id) in [("alpha", store), ("beta", UUID()), ("gamma", UUID())] {
      let daemon = try await DaemonProcess.replica(
        executable: current, root: root, name: name, id: id, group: store, seeds: voters.map(\.node.address))
      let voter = try await RunningVoter(daemon: daemon, logName: "current.log", processes: &processes)
      let bootstrap = voters.first?.daemon
      voters.append(voter)
      if let bootstrap {
        try await bootstrap.waitForServices(from: voter.node)
        _ = try await bootstrap.command(
          ["store", "add-node", id.uuidString, "--request-id", UUID().uuidString],
          timeout: .seconds(15))
      }
    }

    let originalID = UUID()
    let original = RaftRequest.put(key: "before", value: .string("before"), requestID: originalID)
    let receipt = try await voters[0].daemon.forward(original, group: store).writeResult(for: originalID)
    // Keep the OS-assigned ports and give every restarted voter a surviving seed.
    for voter in voters {
      let seeds = voters.filter { $0.node.id != voter.node.id }.map(\.node.address)
      _ = try await NodeConfiguration.update(path: voter.daemon.config) {
        $0.port = voter.node.address.port
        $0.seeds = seeds
      }
      _ = try await runIndra(
        executable: target, arguments: ["config", "check", "--config", voter.daemon.config],
        environment: .inherit, timeout: .seconds(3))
    }
    var expectedBuilds = Array(repeating: formats.current.build, count: voters.count)
    let ids = Set(voters.map(\.node.id))
    let leader = try await voters[0].daemon.waitForRollout(
      store: store, builds: expectedBuilds, leaders: ids, minimumCommit: receipt.index, caughtUpVoters: 3)
    let leaderIndex = try #require(voters.firstIndex { $0.node.id == leader })
    let followers = voters.indices.filter { $0 != leaderIndex }
    for (step, index) in (followers + [leaderIndex]).enumerated() {
      let id = voters[index].node.id
      voters[index].stop.finish()
      try #require(try await processes.next() == id, "The selected voter must exit before the quorum write")
      let survivor = voters[index == leaderIndex ? followers[0] : leaderIndex].daemon
      let eligible = ids.subtracting([id])
      let key = "during-\(step)"
      let requestID = UUID()
      let write = try await survivor.forward(.put(key: key, value: .string(key), requestID: requestID), group: store)
        .writeResult(for: requestID)
      _ = try await survivor.waitForRollout(
        store: store, builds: nil, leaders: eligible, minimumCommit: write.index, caughtUpVoters: 2)

      var restarted = voters[index].daemon
      restarted.executable = target
      voters[index] = try await RunningVoter(daemon: restarted, logName: "target.log", processes: &processes)
      expectedBuilds[index] = formats.target.build
      _ = try await survivor.waitForRollout(
        store: store, builds: expectedBuilds, leaders: id == leader ? eligible : [leader], minimumCommit: write.index,
        caughtUpVoters: 3)
    }

    let finalID = UUID()
    let client = voters[0].daemon
    _ = try await client.forward(.put(key: "after", value: .string("after"), requestID: finalID), group: store)
      .writeResult(for: finalID)
    for key in ["before", "during-0", "during-1", "during-2", "after"] {
      try #require(try await client.forward(.get(key: key), group: store) == .value(.string(key)))
    }
    try #require(try await client.forward(original, group: store) == .applied(receipt))
  }

  private func preflight(current: FilePath, target: FilePath, root: FilePath) async throws -> UpgradePreflight {
    let currentJSON = root.appending("current.json")
    let targetJSON = root.appending("target.json")
    for (executable, path) in [(current, currentJSON), (target, targetJSON)] {
      let json = try await runIndra(
        executable: executable, arguments: ["upgrade", "describe", "--json"],
        environment: .inherit, timeout: .seconds(3))
      try await json.write(
        toFileAt: path, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
    }
    let json = try await runIndra(
      executable: target,
      arguments: ["upgrade", "preflight", "--current", currentJSON.string, "--target", targetJSON.string, "--json"],
      environment: .inherit, timeout: .seconds(3))
    let report = try JSONDecoder().decode(UpgradePreflight.self, from: json)
    try #require(report.compatible)
    return report
  }
}

private struct RunningVoter {
  let daemon: DaemonProcess
  let node: NodeIdentity
  let stop: AsyncStream<Void>.Continuation

  init(daemon: DaemonProcess, logName: String, processes: inout ThrowingTaskGroup<UUID, any Error>) async throws {
    let (ready, startup) = AsyncThrowingStream<NodeIdentity, any Error>.makeStream()
    let (lifetime, stop) = AsyncStream<Void>.makeStream()
    processes.addTask {
      do {
        try await daemon.run(logName: logName, stopWith: .terminate) { identity in
          startup.yield(identity)
          startup.finish()
          for await _ in lifetime {}
        }
        return daemon.id
      } catch {
        startup.finish(throwing: error)
        throw error
      }
    }
    var iterator = ready.makeAsyncIterator()
    guard let node = try await iterator.next() else { throw CancellationError() }
    self.daemon = daemon
    self.node = node
    self.stop = stop
  }
}

extension DaemonProcess {
  fileprivate func waitForRollout(
    store: UUID, builds: [BuildIdentity]?, leaders: Set<UUID>, minimumCommit: UInt64, caughtUpVoters: Int
  )
    async throws -> UUID
  {
    struct Report: Decodable { let rollout: RolloutHealth }
    let expected = builds.map { Dictionary(grouping: $0, by: { $0 }).mapValues(\.count) }
    let report = try await waitForJSON(
      "\(caughtUpVoters) caught-up voters at commit \(minimumCommit)", arguments: ["monitor"], as: Report.self
    ) { report in
      guard let groups = report.rollout.raft, groups.count == 1, let group = groups.first,
        group.store == RaftStoreIdentity(storeID: store.uuidString, bootstrapNode: store.uuidString),
        !group.conflictingLeaders, let leader = group.leaderID.flatMap(UUID.init(uuidString:)),
        leaders.contains(leader), let commit = group.leaderCommitIndex, commit >= minimumCommit, group.voters == 3,
        let count = group.caughtUpVoters, count >= caughtUpVoters
      else { return false }
      guard let expected else { return true }
      let observed = report.rollout.builds
      return observed.count == expected.count
        && expected.allSatisfy { build, count in
          observed.contains {
            $0.build == build && $0.runningNodes == count && $0.suspectNodes == 0 && $0.unavailableNodes == 0
          }
        }
    }
    let group = try #require(report.rollout.raft?.first)
    // An overcount while a voter is stopped must fail immediately, even if a later sample would be accurate.
    try #require(group.caughtUpVoters == caughtUpVoters)
    return try #require(group.leaderID.flatMap(UUID.init(uuidString:)))
  }
}
