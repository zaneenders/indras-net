import Foundation
import IndraJobTestNode
import Subprocess
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraRaft
@testable import IndraRuntime

@Suite(.timeLimit(.minutes(1)))
struct DurableJobFailoverTests {
  @Test func survivingWorkerFinishesJobAfterLeaderCrash() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "IndraJobTestNode")
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: "/tmp/indra-job-XXXXXXXX")
    let group = UUID()

    do {
      let worker = try await DaemonProcess.replica(
        executable: executable, root: root, name: "worker", id: UUID(), group: group, seeds: [])
      try await worker.run(logName: "daemon.log", stopWith: .terminate) { workerNode in
        let voter = try await DaemonProcess.replica(
          executable: executable, root: root, name: "voter", id: UUID(), group: group, seeds: [workerNode.address])
        try await voter.run(logName: "daemon.log", stopWith: .terminate) { voterNode in
          let leader = try await DaemonProcess.replica(
            executable: executable, root: root, name: "leader", id: group, group: group,
            seeds: [workerNode.address, voterNode.address])
          try await crashAndRecover(leader: leader, worker: worker, voter: voter, group: group)
        }
      }
    } catch {
      throw IndraError("\(error)\nDaemon logs retained at \(root)")
    }
    _ = try await files.removeItem(at: root, strategy: .sequential, recursively: true)
  }

  private func crashAndRecover(leader: DaemonProcess, worker: DaemonProcess, voter: DaemonProcess, group: UUID)
    async throws
  {
    let jobID = UUID()
    let survivors = [worker.id.uuidString, voter.id.uuidString]
    let voters = (survivors + [leader.id.uuidString]).sorted()
    let (originalNode, originalTerm) = try await leader.run(logName: "before-crash.log", stopWith: .kill) { node in
      for learner in [worker, voter] {
        let requestID = UUID()
        _ = try await leader.forward(.changeMembership(.add(learner.id), requestID: requestID), group: group)
          .writeResult(for: requestID)
      }
      for daemon in [leader, worker, voter] {
        _ = try await daemon.waitForRaftStatus("the three-voter group with the original leader") {
          $0.hasStableVoters(voters) && $0.leader == leader.id.uuidString
        }
      }

      try await enableWorker(on: leader)
      let submitted = try await NodeControl.command(
        JobTestNode.submitCommand, input: jobID, returning: UUID.self, socket: worker.socket, timeout: .seconds(4))
      try #require(submitted == jobID)
      _ = try await worker.waitFor(
        "the original leader's worker to commit progress on attempt one",
        sample: { _ in try await worker.forward(.jobStatus(jobID), group: group) },
        matching: { reply in
          guard case .job(let job?, _) = reply, case .running(let lease) = job.state else { return false }
          return job.attempts == 1 && lease.workerID == leader.id && lease.progress?.value.completed == 1
        })
      // The surviving worker joins after the first claim so only the leader can start attempt one.
      try await enableWorker(on: worker)
      let status = try await leader.raftStatus(timeout: .seconds(2))
      try #require(status.role == "leader")
      return (node, status.term)
    }

    let elected = try await worker.waitForRaftStatus("a surviving voter to lead in a newer term") {
      $0.hasStableVoters(voters) && $0.term > originalTerm && $0.leader.map(survivors.contains) == true
    }
    let finished = try await worker.waitFor(
      "the job to finish with the original leader down",
      sample: { _ in try await worker.forward(.jobStatus(jobID), group: group) },
      matching: { reply in
        guard case .job(let job?, _) = reply else { return false }
        switch job.state {
        case .succeeded, .failed: return true
        case .queued, .running: return false
        }
      })
    guard case .job(let job?, let attempts) = finished, case .succeeded(let output) = job.state else {
      throw IndraError("Expected a successful retry, got \(finished)")
    }
    try #require(job.submission.id == jobID)
    try #require(job.attempts == 2)
    try #require(try JSONDecoder().decode(String.self, from: output) == "RECOVER ME")
    try #require(attempts.map(\.number) == [1, 2])
    try #require(attempts.map(\.workerID) == [leader.id, worker.id])
    try #require(attempts.map(\.outcome) == [.leaseExpired, .succeeded(output: output)])

    let newLeader = elected.leader == worker.id.uuidString ? worker : voter
    let committed = try await newLeader.raftStatus(timeout: .seconds(2))
    try #require(committed.role == "leader")
    _ = try await NodeConfiguration.update(path: leader.config) { $0.port = originalNode.address.port }
    try await leader.run(logName: "after-restart.log", stopWith: .terminate) { restarted in
      try #require(restarted.endpoint.systemID != originalNode.endpoint.systemID)
      _ = try await leader.waitForRaftStatus("the restarted voter to apply the completed job") {
        $0.hasStableVoters(voters) && $0.term >= elected.term && $0.appliedIndex >= committed.commitIndex
      }
      try #require(try await leader.forward(.jobStatus(jobID), group: group) == finished)
    }
  }

  private func enableWorker(on daemon: DaemonProcess) async throws {
    let enabled = try await NodeControl.command(
      JobTestNode.enableWorkerCommand, input: true, returning: Bool.self, socket: daemon.socket,
      timeout: .seconds(2))
    try #require(enabled)
  }
}
