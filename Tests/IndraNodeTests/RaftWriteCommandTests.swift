import Foundation
import Subprocess
import Testing
import _NIOFileSystem

@testable import IndraRaft
@testable import IndraRuntime

struct RaftWriteCommandTests {
  @Test func raftWritesRequireARequestIDAndReuseItsReceipt() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      var configuration = makeConfiguration(name: "raft", seeds: [])
      configuration.services.replicaHosting = .replica(
        directory: root.appending("raft/raft").string, startup: .bootstrap)
      let daemon = try await DaemonProcess(
        executable: executable, root: root, configuration: configuration)
      let put = ["store", "put", "key", "value"]
      let delete = ["store", "delete", "key"]
      let invalidOptions = [([], "Missing expected argument"), (["--request-id", "invalid"], "Expected a UUID")]
      for command in [put, delete] {
        for (options, diagnostic) in invalidOptions {
          do {
            _ = try await daemon.command(command + options, timeout: .seconds(3))
            Issue.record("Expected request ID validation to fail")
          } catch let failure as DaemonCommandFailure {
            #expect(failure.standardError.contains(diagnostic))
            #expect(failure.standardError.contains("--request-id"))
          }
        }
      }

      let store = daemon.directory.appending("raft")
      try await FileSystem.shared.createDirectory(
        at: store, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      try await daemon.run(
        logName: "daemon.log", stopWith: .terminate
      ) { _ in
        let putID = UUID().uuidString
        let deleteID = UUID().uuidString
        let writes = [
          (put + ["--request-id", putID], "index=1 request_id=\(putID)\n"),
          (delete + ["--request-id", deleteID], "index=2 request_id=\(deleteID) removed=true\n")
        ]
        for (command, expected) in writes {
          let receipt = try await daemon.command(command, timeout: .seconds(3))
          #expect(String(decoding: receipt, as: UTF8.self) == expected)
          #expect(try await daemon.command(command, timeout: .seconds(3)) == receipt)
        }
        let monitor = try await daemon.command(["monitor", "--json"], timeout: .seconds(5))
        let fields = try #require(try JSONSerialization.jsonObject(with: monitor) as? [String: Any])
        let telemetry = try JSONDecoder().decode(MonitorSnapshot.self, from: monitor)
        #expect(telemetry.status.node.id == daemon.id)
        let rollout = try #require(fields["rollout"] as? [String: Any])
        let builds = try #require(rollout["builds"] as? [[String: Any]])
        #expect(builds.count == 1)
        #expect(builds.first?["runningNodes"] as? Int == 1)
        let groups = try #require(rollout["raft"] as? [[String: Any]])
        #expect(groups.count == 1)
        #expect(groups.first?["leaderID"] as? String == daemon.id.uuidString)
        #expect(groups.first?["leaderName"] as? String == "raft")
        #expect(groups.first?["caughtUpVoters"] as? Int == 1)
        #expect(groups.first?["voters"] as? Int == 1)
        let job = JobSubmission(
          id: UUID(), queue: "mail", name: "deliver", version: 2, input: Data("42".utf8), notBefore: 0,
          maximumAttempts: 3, initialRetryDelayMilliseconds: 10, maximumRetryDelayMilliseconds: 100,
          attemptPolicy: .fixedTimeout(milliseconds: 300_000))
        let result = try await NodeControl.command(
          RaftStatus.serviceName, input: RaftRequest.jobMutation(.enqueue(job), requestID: UUID()),
          returning: RaftReply.self, socket: daemon.socket, timeout: .seconds(3))
        try #require(result == .store(.accepted))
        let list = try await daemon.command(["jobs", "list", "--queue", "mail"], timeout: .seconds(3))
        #expect(String(decoding: list, as: UTF8.self).contains("\(job.id)  deliver  2  queued  0"))
        let detail = try await daemon.command(["jobs", "show", job.id.uuidString], timeout: .seconds(3))
        struct Detail: Decodable {
          let job: StoredJob
          let attempts: [JobAttempt]
        }
        let decoded = try JSONDecoder().decode(Detail.self, from: detail)
        #expect(decoded.job.submission == job && decoded.attempts.isEmpty)
      }
    }
  }
}
