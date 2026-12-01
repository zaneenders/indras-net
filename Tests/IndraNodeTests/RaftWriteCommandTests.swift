import Foundation
import Subprocess
import Testing
import _NIOFileSystem

@testable import IndraNode

struct RaftWriteCommandTests {
  @Test func raftWritesRequireARequestIDAndReuseItsReceipt() async throws {
    let executable = try await DaemonProcess.builtExecutable()
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let daemon = try await DaemonProcess(
        executable: executable, root: root, configuration: makeConfiguration(name: "raft", seeds: []))
      let put = ["raft", "put", "key", "value"]
      let delete = ["raft", "delete", "key"]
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
        arguments: ["--raft-directory", store.string], logName: "daemon.log", stopWith: .terminate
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
      }
    }
  }
}
