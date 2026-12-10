import Foundation
import Testing
import _NIOFileSystem

@testable import IndraRuntime

struct ConfigCheckTests {
  @Test func configureReportsActualReloadRestartAndNoOpChanges() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let daemon = try await DaemonProcess(
        executable: executable, root: root, configuration: makeConfiguration(name: "configure", seeds: []))
      let cases: [([String], String)] = [
        (["--name", "renamed"], "Apply this change with indra reload --socket '\(daemon.socket)'"),
        (["--seed", "localhost:7331"], "Apply this change with indra reload"),
        (["--clear-seeds"], "Apply this change with indra reload"),
        (["--name", "renamed", "--clear-seeds", "--disable-blob"], "No changes"),
        (["--name", "mixed", "--port", "7333"], "requires a daemon restart"),
        (["--name", "reload", "--port", "7333"], "Apply this change with indra reload"),
        (["--blob-directory", root.appending("blobs").string], "requires a daemon restart"),
        (["--disable-blob"], "requires a daemon restart"),
        (["--setu-directory", root.appending("shared").string], "requires a daemon restart"),
        (["--disable-setu"], "requires a daemon restart"),
        (["--listen-host", "0.0.0.0"], "requires a daemon restart"),
        (["--advertised-host", "node.test"], "requires a daemon restart"),
        (["--probe-interval-milliseconds", "300"], "requires a daemon restart"),
        (["--request-timeout-milliseconds", "400"], "requires a daemon restart"),
        (["--socket", root.appending("other.sock").string], "requires a daemon restart")
      ]
      for (arguments, message) in cases {
        let output = try await daemon.command(
          ["configure", "--config", daemon.config] + arguments, timeout: .seconds(3))
        #expect(String(decoding: output, as: UTF8.self).contains(message))
      }
      #expect(try await directoryNames(at: root) == ["configure"])
    }
  }

  @Test func checkAcceptsEveryRaftModeWithoutTouchingFilesOrCreatingServices() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let daemon = try await DaemonProcess(
        executable: executable, root: root, configuration: makeConfiguration(name: "check", seeds: []))
      let path = root.appending("staged.json")
      let roles: [ReplicaHosting] = [
        .client(bootstrapNode: UUID()), .replica(directory: root.appending("raft").string, startup: .bootstrap),
        .replica(directory: root.appending("raft").string, startup: .join(bootstrapNode: UUID()))
      ]
      for role in roles {
        var configuration = makeConfiguration(name: "staged", seeds: [])
        configuration.controlSocket = root.appending("staged.sock").string
        configuration.services.replicaHosting = role
        configuration.services.blobDirectory = root.appending("blobs").string
        configuration.services.setuDirectory = root.appending("shared").string
        let bytes = Array(try JSONEncoder().encode(configuration)) + [10, 10]
        try await bytes.write(
          toFileAt: path, absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: .ownerRead))
        let before = try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true)
        let names = try await directoryNames(at: root).sorted()
        let output = try await daemon.command(["config", "check", "--config", path.string], timeout: .seconds(3))
        #expect(String(decoding: output, as: UTF8.self).contains("Valid configuration"))
        #expect(try await [UInt8](contentsOf: path, maximumSizeAllowed: .unlimited) == bytes)
        let after = try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true)
        #expect(before?.lastDataModificationTime == after?.lastDataModificationTime)
        #expect(before?.permissions == after?.permissions)
        #expect(try await directoryNames(at: root).sorted() == names)
      }
    }
  }

  @Test func checkRejectsMalformedStagedFilesAndLeavesThemUnchanged() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let daemon = try await DaemonProcess(
        executable: executable, root: root, configuration: makeConfiguration(name: "check", seeds: []))
      let path = root.appending("staged.json")
      let valid = makeConfiguration(name: "valid", seeds: [])
      let fields = try #require(try JSONSerialization.jsonObject(with: JSONEncoder().encode(valid)) as? [String: Any])
      var unsupported = fields
      unsupported["version"] = NodeConfiguration.schemaRevision + 1
      unsupported["futureSetting"] = true
      var unknown = fields
      unknown["typo"] = true
      var missing = fields
      missing.removeValue(forKey: "controlSocket")
      var invalid = fields
      invalid["port"] = 70_000
      let cases =
        try [unsupported, unknown, missing, invalid].map { Array(try JSONSerialization.data(withJSONObject: $0)) }
        + [Array("{ malformed".utf8)]
      for bytes in cases {
        try await bytes.write(
          toFileAt: path, absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
        await #expect(throws: DaemonCommandFailure.self) {
          try await daemon.command(["config", "check", "--config", path.string], timeout: .seconds(3))
        }
        #expect(try await [UInt8](contentsOf: path, maximumSizeAllowed: .unlimited) == bytes)
      }
      for arguments in [["config", "check"], ["config", "check", "--config", root.appending("missing.json").string]] {
        await #expect(throws: DaemonCommandFailure.self) { try await daemon.command(arguments, timeout: .seconds(3)) }
      }
      let alias = root.appending("alias.json")
      try await FileSystem.shared.createSymbolicLink(at: alias, withDestination: path)
      await #expect(throws: DaemonCommandFailure.self) {
        try await daemon.command(["config", "check", "--config", alias.string], timeout: .seconds(3))
      }
      #expect(try await directoryNames(at: root).sorted() == ["alias.json", "check", "staged.json"])
    }
  }
}
