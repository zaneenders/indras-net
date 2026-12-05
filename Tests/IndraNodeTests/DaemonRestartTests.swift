import Foundation
import NIOCore
import Networking
import Subprocess
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraRuntime

#if canImport(System)
import System
#else
import SystemPackage
#endif

@Suite(.timeLimit(.minutes(1)))
final class DaemonRestartTests {
  @Test func daemonLoadsConfiguredFileServicesOnEachStart() async throws {
    let executable = try await DaemonProcess.builtExecutable()
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let configuration = makeConfiguration(name: "files", seeds: [])
      let daemon = try await DaemonProcess(executable: executable, root: root, configuration: configuration)
      let blob = root.appending("blobs").string
      let setu = root.appending("shared").string
      let blobKey = "indra.blobs.v1." + configuration.storeID.uuidString
      let setuKey = "indra.setu.v1"

      @Sendable func serviceKeys() async throws -> Set<String> {
        let data = try await daemon.command(["services", "--json"], timeout: .seconds(3))
        return Set(try JSONDecoder().decode([DiscoveredService].self, from: data).map(\.registration.key))
      }

      try await daemon.run(logName: "initial.log", stopWith: .terminate) { _ in
        _ = try await daemon.command(
          ["configure", "--config", daemon.config, "--blob-directory", blob, "--setu-directory", setu],
          timeout: .seconds(3))
        let keys = try await serviceKeys()
        #expect(keys.contains("indra.health.v1"))
        #expect(keys.isDisjoint(with: [blobKey, setuKey]))
      }
      try await daemon.run(logName: "enabled.log", stopWith: .terminate) { identity in
        #expect(identity.id == configuration.id)
        #expect(try await serviceKeys().isSuperset(of: [blobKey, setuKey]))
        _ = try await daemon.command(["configure", "--config", daemon.config, "--disable-setu"], timeout: .seconds(3))
      }
      try await daemon.run(logName: "blob-only.log", stopWith: .terminate) { identity in
        #expect(identity.id == configuration.id)
        let keys = try await serviceKeys()
        #expect(keys.contains(blobKey))
        #expect(!keys.contains(setuKey))
      }
      for option in ["--socket", "--blob-directory", "--setu-directory"] {
        do {
          _ = try await daemon.command(
            ["daemon", "--config", root.appending("missing.json").string, option, blob],
            timeout: .seconds(3))
          Issue.record("The daemon accepted \(option)")
        } catch let failure as DaemonCommandFailure {
          #expect(failure.standardError.contains("Unknown option '\(option)'"))
        }
      }
    }
  }

  @Test(arguments: [false, true])
  func serviceDiscoveryRecoversAfterDaemonCrash(changePort: Bool) async throws {
    let executable = try await DaemonProcess.builtExecutable()
    let files = FileSystem.shared

    let root = try await files.createTemporaryDirectory(template: "/tmp/indra-restart-XXXXXXXX")
    do {
      var configuration = makeConfiguration(name: "alpha", seeds: [])
      configuration.cluster = UUID().uuidString
      let cluster = configuration.cluster
      let alpha = try await DaemonProcess(executable: executable, root: root, configuration: configuration)
      try await alpha.run(logName: "daemon.log", stopWith: .terminate) { alphaIdentity in
        var configuration = makeConfiguration(name: "beta", seeds: [alphaIdentity.address])
        configuration.cluster = cluster
        let beta = try await DaemonProcess(executable: executable, root: root, configuration: configuration)

        let (original, nextListener) = try await beta.run(
          logName: "before-crash.log", stopWith: .kill
        ) { identity in
          try await alpha.waitForServices(from: identity)
          let pong = try await alpha.ping(node: identity.id)
          try #require(pong.node.endpoint == identity.endpoint)
          let reservation = changePort ? try await TCP.listen(host: "127.0.0.1", port: 0) : nil
          return (identity, reservation)
        }
        defer { nextListener?.channel.close(promise: nil) }

        let staleSocket = try await files.info(forFileAt: FilePath(beta.socket), infoAboutSymbolicLink: true)
        try #require(staleSocket?.type == .socket)
        _ = try await alpha.waitForJSON(
          "Beta's services to disappear", arguments: ["services"], as: [DiscoveredService].self
        ) { services in
          services.contains { $0.node.id == alphaIdentity.id } && services.allSatisfy { $0.node.id != original.id }
        }

        let port = nextListener?.channel.localAddress?.port ?? original.endpoint.port
        _ = try await NodeConfiguration.update(path: beta.config) { $0.port = port }
        try await nextListener?.channel.close()
        try await beta.run(logName: "after-crash.log", stopWith: .terminate) { replacement in
          try #require(replacement.id == original.id)
          try #require((replacement.address != original.address) == changePort)
          try #require(replacement.endpoint.systemID != original.endpoint.systemID)
          try await alpha.waitForServices(from: replacement)
          let pong = try await alpha.ping(node: replacement.id)
          try #require(pong.node.id == replacement.id)
          try #require(pong.node.endpoint == replacement.endpoint)
        }
      }
    } catch {
      throw IndraError("\(error)\nDaemon logs retained at \(root)")
    }
    _ = try await files.removeItem(at: root, strategy: .sequential, recursively: true)
  }
}

struct DaemonProcess: Sendable {
  let executable: FilePath
  let directory: FilePath
  let id: UUID

  var config: String { directory.appending("config.json").string }
  var socket: String { directory.appending("control.sock").string }

  static func builtExecutable() async throws -> FilePath {
    #if os(macOS)
    let products = Bundle(for: DaemonRestartTests.self).bundleURL.deletingLastPathComponent()
    #else
    let products = URL(filePath: CommandLine.arguments[0]).deletingLastPathComponent()
    #endif
    let executable = FilePath(products.path).appending("indra")
    let info = try await FileSystem.shared.info(forFileAt: executable, infoAboutSymbolicLink: false)
    try #require(
      info?.type == .regular
        && info?.permissions.isDisjoint(with: [.ownerExecute, .groupExecute, .otherExecute]) == false,
      "Missing built CLI at \(executable)")
    return executable
  }

  init(executable: FilePath, root: FilePath, configuration: NodeConfiguration) async throws {
    self.executable = executable
    self.directory = root.appending(configuration.name)
    self.id = configuration.id
    var configuration = configuration
    configuration.controlSocket = socket
    try await configuration.create(path: config)
  }

  func run<Value: Sendable>(
    logName: String, stopWith signal: Signal,
    _ body: @Sendable (NodeIdentity) async throws -> Value
  ) async throws -> Value {
    let logPath = directory.appending(logName)
    let handle = try await FileSystem.shared.openFile(
      forWritingAt: logPath,
      options: .init(
        existingFile: .none, newFile: .init(permissions: .ownerReadWrite, transactionalCreation: false),
        followSymbolicLinks: false, closeOnExec: true))
    let log = try handle.detachUnsafeFileDescriptor()
    defer { try? log.close() }

    var options = PlatformOptions()
    options.teardownSequence = [.gracefulShutDown(toProcessGroup: false, allowedDurationToNextStep: .seconds(2))]
    let result = try await Subprocess.run(
      .path(.init(executable.string)),
      arguments: Arguments(["daemon", "--config", config]),
      environment: .inherit, workingDirectory: nil, platformOptions: options, input: .none,
      output: .fileDescriptor(.init(rawValue: log.rawValue), closeAfterSpawningProcess: false),
      error: .combinedWithOutput
    ) { process in
      let status = try await waitForJSON("daemon readiness", arguments: ["status"], as: NodeStatus.self) {
        $0.node.id == id
      }
      let value = try await body(status.node)
      await process.teardown(using: [
        .send(signal: signal, toProcessGroup: false, allowedDurationToNextStep: .seconds(2))
      ])
      return value
    }
    let expected: TerminationStatus = signal == .kill ? .signaled(signal.rawValue) : .exited(0)
    try #require(result.terminationStatus == expected, "See \(logPath)")
    return result.closureResult
  }

  func waitForServices(from peer: NodeIdentity) async throws {
    _ = try await waitForJSON(
      "services from \(peer.name) at \(peer.endpoint)", arguments: ["services"], as: [DiscoveredService].self
    ) { services in
      let registrations = services.filter { $0.node.id == peer.id }.map(\.registration)
      return registrations.contains { $0.key == "indra.receptionist.v1" }
        && registrations.allSatisfy { $0.address.endpoint == peer.endpoint }
    }
  }

  func ping(node: UUID) async throws -> PingResult {
    let data = try await command(["ping", node.uuidString, "--json"], timeout: .seconds(2))
    return try JSONDecoder().decode(PingResult.self, from: data)
  }

  func waitForJSON<Value: Decodable>(
    _ phase: String, arguments: [String], as type: Value.Type, matching: (Value) -> Bool
  ) async throws -> Value {
    try await waitFor(
      phase,
      sample: { timeout in
        let data = try await command(arguments + ["--json"], timeout: timeout)
        return try JSONDecoder().decode(type, from: data)
      }, matching: matching)
  }

  func waitFor<Value>(
    _ phase: String, sample: (Duration) async throws -> Value, matching: (Value) -> Bool
  ) async throws -> Value {
    let deadline = ContinuousClock.now.advanced(by: .seconds(8))
    var lastResponse = "None"
    var lastError = "None"
    while ContinuousClock.now < deadline {
      try Task.checkCancellation()
      do {
        let timeout = min(.seconds(2), ContinuousClock.now.duration(to: deadline))
        let response = try await sample(timeout)
        lastResponse = String(describing: response)
        if matching(response) { return response }
      } catch {
        lastError = String(describing: error)
      }
      try await Task.sleep(for: .milliseconds(50))
    }
    throw IndraError(
      """
      Timed out waiting for \(phase) at \(socket)
      Last response: \(lastResponse)
      Last error: \(lastError)
      """)
  }

  func command(_ arguments: [String], timeout: Duration) async throws -> Data {
    let command = arguments.joined(separator: " ")
    return try await withDeadline(
      deadline: .now.advanced(by: timeout), timeoutError: IndraError("indra \(command) timed out")
    ) {
      let result = try await Subprocess.run(
        .path(.init(executable.string)), arguments: Arguments(arguments),
        environment: .inherit.updating(["INDRA_SOCKET": socket]), workingDirectory: nil,
        platformOptions: PlatformOptions(), input: .none,
        output: .data(limit: 65_536), error: .string(limit: 16_384))
      guard result.terminationStatus.isSuccess else {
        throw DaemonCommandFailure(
          arguments: arguments, status: result.terminationStatus, standardError: result.standardError)
      }
      return result.standardOutput
    }
  }
}

struct DaemonCommandFailure: Error, CustomStringConvertible {
  let arguments: [String]
  let status: TerminationStatus
  let standardError: String

  var description: String {
    "indra \(arguments.joined(separator: " ")) \(status)\n\(standardError)"
  }
}
