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
  @Test func initializeAndConfigureThroughCLI() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let environment = Environment.inherit.updating(["XDG_CONFIG_HOME": root.string, "XDG_RUNTIME_DIR": root.string])
      @Sendable func run(_ arguments: [String]) async throws {
        _ = try await runIndra(
          executable: executable, arguments: arguments, environment: environment, timeout: .seconds(3))
      }

      let store = UUID()
      let bootstrap = UUID()
      let client = root.appending("indra/config.json")
      try await run(["init", "--store-id", store.uuidString, "--bootstrap-node", bootstrap.uuidString])
      let bytes = try await [UInt8](contentsOf: client, maximumSizeAllowed: .unlimited)
      let fields = try #require(try JSONSerialization.jsonObject(with: Data(bytes)) as? [String: Any])
      let services = try #require(fields["services"] as? [String: Any])
      #expect(fields["version"] as? Int == NodeConfiguration.schemaRevision)
      #expect(services["blobDirectory"] is NSNull)
      #expect(services["setuDirectory"] is NSNull)
      let raft = try #require(services["raft"] as? [String: Any])
      #expect(raft["mode"] as? String == "client")
      #expect(raft["bootstrapNode"] as? String == bootstrap.uuidString)
      #expect(services["replicaHosting"] == nil)
      let defaults = try await NodeConfiguration.load(path: client.string)
      #expect(
        defaults
          == NodeConfiguration(
            id: defaults.id, name: ProcessInfo.processInfo.hostName, cluster: "indra", storeID: store,
            services: .init(replicaHosting: .client(bootstrapNode: bootstrap), blobDirectory: nil, setuDirectory: nil),
            controlSocket: root.appending("indra/control.sock").string, listenHost: "127.0.0.1",
            advertisedHost: "127.0.0.1",
            port: 7331, seeds: [], probeIntervalMilliseconds: 3000, requestTimeoutMilliseconds: 2000))

      let replica = root.appending("replica.json")
      let node = UUID()
      let storeDirectory = root.appending("raft").string
      let original = root.appending("original.json").string
      try await run([
        "init", "--config", original, "--node-id", bootstrap.uuidString, "--store-id", store.uuidString,
        "--replica-directory", storeDirectory, "--replica-startup", "bootstrap"
      ])
      let voter = try await NodeConfiguration.load(path: original)
      #expect(voter.id == bootstrap)
      #expect(voter.services.replicaHosting == .replica(directory: storeDirectory, startup: .bootstrap))
      let blob = root.appending("blobs").string
      let setu = root.appending("shared").string
      let socket = root.appending("replica.sock").string
      try await run([
        "init", "--config", replica.string, "--node-id", node.uuidString, "--store-id", store.uuidString,
        "--replica-directory", storeDirectory, "--replica-startup", "join", "--bootstrap-node", bootstrap.uuidString,
        "--name", "beta", "--cluster", "test", "--socket", socket, "--listen-host", "0.0.0.0",
        "--advertised-host", "beta.test", "--port", "7432", "--seed", "[::1]:7431", "--seed", "alpha.test:7432",
        "--probe-interval-milliseconds", "450", "--request-timeout-milliseconds", "350",
        "--blob-directory", blob, "--setu-directory", setu
      ])
      var expected = NodeConfiguration(
        id: node, name: "beta", cluster: "test", storeID: store,
        services: .init(
          replicaHosting: .replica(directory: storeDirectory, startup: .join(bootstrapNode: bootstrap)),
          blobDirectory: blob, setuDirectory: setu),
        controlSocket: socket, listenHost: "0.0.0.0", advertisedHost: "beta.test", port: 7432,
        seeds: [PeerAddress(host: "::1", port: 7431), PeerAddress(host: "alpha.test", port: 7432)],
        probeIntervalMilliseconds: 450, requestTimeoutMilliseconds: 350)
      #expect(try await NodeConfiguration.load(path: replica.string) == expected)

      let configure = ["configure", "--config", replica.string]
      try await run(configure + ["--disable-blob", "--name", "renamed"])
      expected.name = "renamed"
      expected.services.blobDirectory = nil
      #expect(try await NodeConfiguration.load(path: replica.string) == expected)
      try await run(configure + ["--clear-seeds", "--disable-setu"])
      expected.services.setuDirectory = nil
      expected.seeds = []
      #expect(try await NodeConfiguration.load(path: replica.string) == expected)

      // A no-op edit should preserve even the existing file's formatting.
      let formatted = try await [UInt8](contentsOf: replica, maximumSizeAllowed: .unlimited) + [10]
      try await formatted.write(
        toFileAt: replica, absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
      try await run(configure + ["--name", "renamed", "--disable-setu", "--clear-seeds"])
      await #expect(throws: DaemonCommandFailure.self) { try await run(configure) }
      #expect(try await [UInt8](contentsOf: replica, maximumSizeAllowed: .unlimited) == formatted)
    }
  }

  @Test func configureAndDaemonRejectMalformedSavedSettings() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let daemon = try await DaemonProcess(
        executable: executable, root: root, configuration: makeConfiguration(name: "invalid", seeds: []))
      let path = FilePath(daemon.config)
      let bytes = try await [UInt8](contentsOf: path, maximumSizeAllowed: .unlimited)
      let fields = try #require(try JSONSerialization.jsonObject(with: Data(bytes)) as? [String: Any])
      var missing = fields
      var services = try #require(fields["services"] as? [String: Any])
      services.removeValue(forKey: "blobDirectory")
      missing["services"] = services
      var null = fields
      null["name"] = NSNull()
      var unknown = fields
      unknown["extraSetting"] = true
      var unsupported = fields
      unsupported["version"] = NodeConfiguration.schemaRevision + 1
      for (key, malformed) in [
        ("blobDirectory", missing), ("name", null), ("extraSetting", unknown), ("version", unsupported)
      ] {
        let data = try JSONSerialization.data(withJSONObject: malformed)
        try await Array(data).write(
          toFileAt: path, absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
        for command in [["configure", "--name", "renamed"], ["daemon"]] {
          do {
            _ = try await daemon.command(command + ["--config", path.string], timeout: .seconds(2))
            Issue.record("Command \(command) accepted invalid setting \(key)")
          } catch let failure as DaemonCommandFailure {
            #expect(failure.standardError.contains(key))
          }
        }
        #expect(try await [UInt8](contentsOf: path, maximumSizeAllowed: .unlimited) == Array(data))
        #expect(
          try await FileSystem.shared.info(forFileAt: FilePath(daemon.socket), infoAboutSymbolicLink: true) == nil)
      }
    }
  }

  @Test func daemonLoadsConfiguredFileServicesOnEachStart() async throws {
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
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
    let executable = try await DaemonProcess.builtExecutable(named: "indra")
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
  var executable: FilePath
  let directory: FilePath
  let id: UUID

  var config: String { directory.appending("config.json").string }
  var socket: String { directory.appending("control.sock").string }

  static func builtExecutable(named name: String) async throws -> FilePath {
    #if os(macOS)
    let products = Bundle(for: DaemonRestartTests.self).bundleURL.deletingLastPathComponent()
    #else
    let products = URL(filePath: CommandLine.arguments[0]).deletingLastPathComponent()
    #endif
    let executable = FilePath(products.path).appending(name)
    let info = try await FileSystem.shared.info(forFileAt: executable, infoAboutSymbolicLink: false)
    try #require(
      info?.type == .regular
        && info?.permissions.isDisjoint(with: [.ownerExecute, .groupExecute, .otherExecute]) == false,
      "Missing executable at \(executable)")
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
      let status = try await waitFor(
        "daemon readiness",
        sample: { timeout in
          guard case .status(let status) = try await NodeControl.request(.status, socket: socket, timeout: timeout)
          else { throw IndraError("Expected daemon status") }
          return status
        }, matching: { $0.node.id == id })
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
    try await runIndra(
      executable: executable, arguments: arguments, environment: .inherit.updating(["INDRA_SOCKET": socket]),
      timeout: timeout)
  }
}

func runIndra(
  executable: FilePath, arguments: [String], environment: Environment, timeout: Duration
) async throws -> Data {
  let command = arguments.joined(separator: " ")
  return try await withDeadline(
    deadline: .now.advanced(by: timeout), timeoutError: IndraError("indra \(command) timed out")
  ) {
    let result = try await Subprocess.run(
      .path(.init(executable.string)), arguments: Arguments(arguments), environment: environment,
      workingDirectory: nil, platformOptions: PlatformOptions(), input: .none,
      output: .data(limit: 65_536), error: .string(limit: 16_384))
    guard result.terminationStatus.isSuccess else {
      throw DaemonCommandFailure(
        arguments: arguments, status: result.terminationStatus, standardError: result.standardError)
    }
    return result.standardOutput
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
