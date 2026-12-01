import Foundation
import Subprocess
import Testing
import _NIOFileSystem

@testable import IndraNode
@testable import IndraRaft

@Suite(.timeLimit(.minutes(1)))
struct RaftVoterReplacementTests {
  @Test func replacesFailedLeaderAndKeepsRetiredVoterOut() async throws {
    let executable = try await DaemonProcess.builtExecutable()
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: "/tmp/indra-raft-XXXXXXXX")
    do {
      try await replaceFailedLeader(executable: executable, root: root)
    } catch {
      throw IndraError("\(error)\nDaemon logs retained at \(root)")
    }
    _ = try await files.removeItem(at: root, strategy: .sequential, recursively: true)
  }

  private func replaceFailedLeader(executable: FilePath, root: FilePath) async throws {
    let group = UUID()

    @Sendable func replica(_ name: String, id: UUID, seeds: [PeerAddress]) async throws -> DaemonProcess {
      var configuration = makeConfiguration(name: name, seeds: seeds)
      configuration.id = id
      configuration.cluster = group.uuidString
      configuration.requestTimeoutMilliseconds = 1_000
      let daemon = try await DaemonProcess(executable: executable, root: root, configuration: configuration)
      try await FileSystem.shared.createDirectory(
        at: daemon.raftDirectory, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      return daemon
    }

    let alpha = try await replica("alpha", id: UUID(), seeds: [])
    try await alpha.runRaft(join: group, logName: "daemon.log", stopWith: .terminate) { alphaNode in
      let beta = try await replica("beta", id: UUID(), seeds: [alphaNode.address])
      try await beta.runRaft(join: group, logName: "daemon.log", stopWith: .terminate) { betaNode in
        let seeds = [alphaNode.address, betaNode.address]
        let retired = try await replica("original", id: group, seeds: seeds)
        let initialVoters = [alpha.id, beta.id, retired.id].map(\.uuidString).sorted()
        let key = "example"
        let initialValue = RaftValue.string("before failover")
        let requestID = UUID()
        let original = RaftRequest.put(key: key, value: initialValue, requestID: requestID)
        let receipt = try await retired.runRaft(join: nil, logName: "before-crash.log", stopWith: .kill) { _ in
          for daemon in [retired, alpha, beta] {
            _ = try await daemon.waitForRaftStatus("the initial three-voter group") {
              $0.hasStableVoters(initialVoters) && $0.leader == group.uuidString
            }
          }
          let reply = try await retired.forward(original, group: group)
          guard case .applied(let receipt) = reply, receipt.requestID == requestID else {
            throw IndraError("Expected the original write receipt, got \(reply)")
          }
          return receipt
        }

        let survivors = [alpha.id.uuidString, beta.id.uuidString]
        let elected = try await alpha.waitForRaftStatus("a surviving voter to be elected leader") { status in
          status.hasStableVoters(initialVoters) && status.leader.map(survivors.contains) == true
        }
        _ = try await beta.waitForRaftStatus("the second survivor to see the new leader") {
          $0.leader == elected.leader
        }
        try #require(try await beta.forward(.get(key: key), group: group) == .value(initialValue))
        let operatorNode = elected.leader == alpha.id.uuidString ? beta : alpha

        let replacement = try await replica("replacement", id: UUID(), seeds: seeds)
        let arguments = ["raft", "replace-voter", retired.id.uuidString, replacement.id.uuidString]
        do {
          _ = try await operatorNode.command(arguments, timeout: .seconds(8))
          Issue.record("Expected voter replacement to require an admitted reader")
        } catch let failure as DaemonCommandFailure {
          try #require(failure.standardError.contains("The replacement must first join the Raft group as a reader"))
        }

        try await replacement.runRaft(join: group, logName: "daemon.log", stopWith: .terminate) { _ in
          let replacementID = replacement.id.uuidString
          let caughtUp = try await replacement.waitForRaftStatus("the replacement to apply the original write") {
            $0.appliedIndex >= receipt.index && $0.configuration?.readers.contains(replacementID) == true
          }
          try #require(caughtUp.hasStableVoters(initialVoters))

          let result = try await operatorNode.command(arguments, timeout: .seconds(8))
          let confirmation = "retired=\(retired.id.uuidString) voter=\(replacementID)\n"
          try #require(String(decoding: result, as: UTF8.self) == confirmation)
          let finalVoters = (survivors + [replacementID]).sorted()
          let committed = try await replacement.waitForRaftStatus("the committed voter replacement") {
            $0.hasStableVoters(finalVoters)
          }
          try #require(try await operatorNode.command(arguments, timeout: .seconds(8)) == result)
          let retried = try await replacement.raftStatus(timeout: .seconds(2))
          try #require(retried.commitIndex == committed.commitIndex)
          try #require(try await replacement.forward(.get(key: key), group: group) == .value(initialValue))

          let updatedValue = RaftValue.string("after replacement")
          let updated = RaftRequest.put(key: key, value: updatedValue, requestID: UUID())
          let reply = try await replacement.forward(updated, group: group)
          guard case .applied(let updateReceipt) = reply, updateReceipt.index > receipt.index else {
            throw IndraError("Expected a new committed write, got \(reply)")
          }
          try #require(try await alpha.forward(original, group: group) == .applied(receipt))
          try #require(try await beta.forward(.get(key: key), group: group) == .value(updatedValue))

          try await retired.runRaft(join: nil, logName: "after-restart.log", stopWith: .terminate) { retiredNode in
            try await beta.waitForServices(from: retiredNode)
            try #require(try await beta.forward(.get(key: key), group: group) == .value(updatedValue))
            for daemon in [alpha, beta, replacement] {
              _ = try await daemon.waitForRaftStatus("the active voter set after the retired node reconnects") {
                $0.hasStableVoters(finalVoters) && $0.configuration?.readers.contains(group.uuidString) == false
              }
            }
          }
        }
      }
    }
  }
}

private extension DaemonProcess {
  var raftDirectory: FilePath { directory.appending("raft") }

  func runRaft<Value: Sendable>(
    join: UUID?, logName: String, stopWith signal: Signal, _ body: @Sendable (NodeIdentity) async throws -> Value
  ) async throws -> Value {
    var arguments = ["--raft-directory", raftDirectory.string]
    if let join { arguments += ["--raft-join", join.uuidString] }
    return try await run(arguments: arguments, logName: logName, stopWith: signal, body)
  }

  func raftStatus(timeout: Duration) async throws -> RaftStatus {
    let reply = try await NodeControl.command(
      RaftStatus.serviceName, input: RaftRequest.status, returning: RaftReply.self, socket: socket, timeout: timeout)
    guard case .status(let status) = reply else { throw IndraError("Expected Raft status, got \(reply)") }
    return status
  }

  func waitForRaftStatus(_ phase: String, matching: (RaftStatus) -> Bool) async throws -> RaftStatus {
    try await waitFor(phase, sample: { timeout in
      try await raftStatus(timeout: timeout)
    }, matching: matching)
  }

  func forward(_ request: RaftRequest, group: UUID) async throws -> RaftReply {
    try await NodeControl.command(
      RaftForward.commandName, input: RaftForward(peer: nil, group: group.uuidString, request: request),
      returning: RaftReply.self, socket: socket, timeout: .seconds(8))
  }
}

private extension RaftStatus {
  func hasStableVoters(_ voters: [String]) -> Bool {
    configuration?.voters == voters && configuration?.previousVoters == nil
  }
}
