import Foundation
import Testing
import _NIOFileSystem

@testable import IndraRuntime

#if canImport(Darwin)
import Darwin
#elseif canImport(Musl)
import Musl
#else
import Glibc
#endif

struct ConfigurationTests {
  @Test func addressesSupportIPv6AndRejectWildcards() throws {
    #expect(try PeerAddress("[::1]:7331") == PeerAddress(host: "::1", port: 7331))
    #expect(try PeerAddress("host.example:7331").description == "host.example:7331")
    for invalid in ["host", "host:0", "host:65536", "0.0.0.0:7331", "[::]:7331", "bad host:7331"] {
      #expect(throws: IndraError.self) { try PeerAddress(invalid) }
    }
  }

  @Test func configurationRoundTripsWithoutOverwritingIdentity() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let path = root.appending("node/config.json").string
    var configuration = makeConfiguration(name: "first", seeds: [])
    configuration.services.blobDirectory = "/var/lib/indra/blobs"
    configuration.services.setuDirectory = "/srv/shared"
    let created = try await configuration.create(path: path)
    let loaded = try await NodeConfigurationFile(loading: path)
    #expect(created.configuration == configuration)
    #expect(loaded.configuration == created.configuration)
    #expect(loaded.path == path && created.path == path)
    await #expect(throws: (any Error).self) {
      try await makeConfiguration(name: "second", seeds: []).create(path: path)
    }
    #expect(try await NodeConfiguration.load(path: path).id == configuration.id)
    var updated = configuration
    updated.name = "renamed"
    updated.seeds = [PeerAddress(host: "localhost", port: 7332)]
    #expect(configuration.canReload(updated))
    updated.services.replicaHosting = .client(bootstrapNode: UUID())
    #expect(!configuration.canReload(updated))
    updated.services.replicaHosting = configuration.services.replicaHosting
    updated.port = 7333
    #expect(!configuration.canReload(updated))
    updated = configuration
    updated.services.blobDirectory = nil
    #expect(!configuration.canReload(updated))
    updated = configuration
    updated.services.setuDirectory = nil
    #expect(!configuration.canReload(updated))
    updated = configuration
    updated.controlSocket = "/srv/indra/new.sock"
    #expect(!configuration.canReload(updated))
  }

  @Test func versionTwoRequiresServicesAndControlSocket() throws {
    let node = makeConfiguration(name: "configured", seeds: [])
    let encoded = try JSONEncoder().encode(node)
    let fields = try #require(try JSONSerialization.jsonObject(with: encoded) as? [String: Any])
    for required in ["services", "controlSocket"] {
      var missing = fields
      missing.removeValue(forKey: required)
      let json = try JSONSerialization.data(withJSONObject: missing)
      #expect(throws: DecodingError.self) { try JSONDecoder().decode(NodeConfiguration.self, from: json) }
    }
    var unsupported = fields
    unsupported["version"] = 1
    let json = try JSONSerialization.data(withJSONObject: unsupported)
    let decoded = try JSONDecoder().decode(NodeConfiguration.self, from: json)
    #expect(throws: IndraError.self) { try decoded.validate() }
  }

  @Test(arguments: ["", "relative", "/invalid\0name"])
  func enabledServicesRequireAbsoluteDirectoryPaths(_ invalid: String) {
    var node = makeConfiguration(name: "invalid-directory", seeds: [])
    node.services.replicaHosting = .replica(directory: invalid, startup: .bootstrap)
    #expect(throws: IndraError.self) { try node.validate() }
    node.services.replicaHosting = .client(bootstrapNode: UUID())
    node.services.blobDirectory = invalid
    #expect(throws: IndraError.self) { try node.validate() }
    node.services.blobDirectory = nil
    node.services.setuDirectory = invalid
    #expect(throws: IndraError.self) { try node.validate() }
  }

  @Test(arguments: [
    "relative.sock", "", "/run/", "/run/.", "/run/..", "/bad\0socket", "/" + String(repeating: "s", count: 103)
  ])
  func controlSocketRequiresAnAbsoluteFilePathThatFitsUnixSocketLimits(_ invalid: String) {
    var node = makeConfiguration(name: "invalid-socket", seeds: [])
    node.controlSocket = invalid
    #expect(throws: IndraError.self) { try node.validate() }
  }

  @Test(arguments: [#"{"client":{}}"#, #"{"client":{"bootstrapNode":"invalid"}}"#])
  func clientHostingRequiresABootstrapUUID(json: String) {
    #expect(throws: DecodingError.self) {
      try JSONDecoder().decode(ReplicaHosting.self, from: Data(json.utf8))
    }
  }

  @Test(arguments: [#""join""#, #"{"join":{}}"#, #"{"join":{"bootstrapNode":"invalid"}}"#])
  func joinStartupRequiresABootstrapUUID(json: String) {
    #expect(throws: DecodingError.self) {
      try JSONDecoder().decode(ReplicaStartup.self, from: Data(json.utf8))
    }
  }

  @Test func replicaStartupRoundTripsTheOriginalBootstrap() throws {
    let startup = ReplicaStartup.join(bootstrapNode: UUID())
    let encoded = try JSONEncoder().encode(startup)
    #expect(try JSONDecoder().decode(ReplicaStartup.self, from: encoded) == startup)
    #expect(try JSONDecoder().decode(ReplicaStartup.self, from: Data(#""bootstrap""#.utf8)) == .bootstrap)
  }

  @Test func stagingUsesTheFilesystemResolvedConfigurationParent() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let nested = root.appending("actual/child")
    try await files.createDirectory(at: nested, withIntermediateDirectories: true, permissions: .ownerReadWriteExecute)
    try await files.createSymbolicLink(at: root.appending("link"), withDestination: nested)
    let path = root.appending("link/../config.json").string
    try await makeConfiguration(name: "before", seeds: []).create(path: path)
    let configuration = try await NodeConfiguration.update(path: path) { $0.name = "after" }
    #expect(try await NodeConfiguration.load(path: root.appending("actual/config.json").string) == configuration)
    #expect(try await directoryNames(at: root).sorted() == ["actual", "link"])
  }

  @Test func concurrentExclusiveSavesPublishExactlyOneConfiguration() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let path = root.appending("node/config.json").string
    let configurations = [makeConfiguration(name: "first", seeds: []), makeConfiguration(name: "second", seeds: [])]
    let saved = await withTaskGroup(of: NodeConfiguration?.self) { tasks in
      for configuration in configurations {
        tasks.addTask {
          do {
            try await configuration.create(path: path)
            return configuration
          } catch {
            return nil
          }
        }
      }
      var saved: [NodeConfiguration] = []
      for await configuration in tasks {
        if let configuration { saved.append(configuration) }
      }
      return saved
    }
    #expect(try await [NodeConfiguration.load(path: path)] == saved)
  }

  @Test func concurrentEditsPreserveBothChangedFields() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let path = root.appending("config.json").string
      let original = makeConfiguration(name: "before", seeds: [])
      try await original.create(path: path)
      let seed = PeerAddress(host: "seed", port: 7331)
      async let renamed = NodeConfiguration.update(path: path) { $0.name = "after" }
      async let seeded = NodeConfiguration.update(path: path) { $0.seeds.append(seed) }
      _ = try await (renamed, seeded)
      var expected = original
      expected.name = "after"
      expected.seeds = [seed]
      #expect(try await NodeConfiguration.load(path: path) == expected)
    }
  }

  @Test func configurationReadsAndUpdatesRejectAliasesToTheFinalFile() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let target = root.appending("config.json")
      let alias = root.appending("alias.json")
      let original = makeConfiguration(name: "original", seeds: [])
      try await original.create(path: target.string)
      try await FileSystem.shared.createSymbolicLink(at: alias, withDestination: target)
      for path in [alias.string, target.string + "\0other", target.string + "/"] {
        await #expect(throws: (any Error).self) { try await NodeConfiguration.load(path: path) }
        await #expect(throws: (any Error).self) { try await NodeConfigurationFile(loading: path) }
        await #expect(throws: (any Error).self) {
          try await NodeConfiguration.update(path: path) { $0.name = "changed" }
        }
      }
      #expect(try await FileSystem.shared.info(forFileAt: alias, infoAboutSymbolicLink: true)?.type == .symlink)
      #expect(try await NodeConfiguration.load(path: target.string) == original)
    }
  }

  @Test func configurationEditsCannotReplaceNodeClusterOrStoreIdentity() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let path = root.appending("config.json").string
      let original = makeConfiguration(name: "original", seeds: [])
      try await original.create(path: path)
      let edits: [@Sendable (inout NodeConfiguration) -> Void] = [
        { $0.id = UUID() }, { $0.cluster = "other-cluster" }, { $0.storeID = UUID() }
      ]
      for edit in edits {
        await #expect(throws: IndraError.self) { try await NodeConfiguration.update(path: path, edit: edit) }
      }
      #expect(try await NodeConfiguration.load(path: path) == original)
    }
  }

  @Test func clientSocketPrecedenceAndInvalidDefaultConfiguration() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      // Change the environment in a dedicated process so parallel tests keep their own socket selection.
      _ = try await #require(processExitsWith: .success) { [configHome = root.string as String] in
        try setSocketTestEnvironment("XDG_CONFIG_HOME", value: configHome)
        try setSocketTestEnvironment("XDG_RUNTIME_DIR", value: "/run/user/test")
        try setSocketTestEnvironment("INDRA_SOCKET", value: nil)
        let fallback = "/run/user/test/indra/control.sock"
        try #require(try await NodePaths.socket(override: nil) == fallback)
        let path = try await NodePaths.configuration(override: nil)
        var configuration = makeConfiguration(name: "default", seeds: [])
        configuration.controlSocket = "/run/configured/control.sock"
        let changedDirectory = unsafe chdir(configHome)
        try #require(changedDirectory == 0)
        let relative = "indra/config.json"
        let expectedPath = try await FileSystem.shared.currentWorkingDirectory.appending(relative).string
        let created = try await configuration.create(path: relative)
        let loaded = try await NodeConfigurationFile(loading: relative)
        try #require(created.path == expectedPath && loaded.path == expectedPath)
        try #require(loaded.configuration == created.configuration)
        try #require(try await NodePaths.socket(override: nil) == configuration.controlSocket)
        try setSocketTestEnvironment("INDRA_SOCKET", value: "/run/environment/control.sock")
        try #require(try await NodePaths.defaultSocket() == fallback)
        try #require(try await NodePaths.socket(override: nil) == "/run/environment/control.sock")
        try #require(try await NodePaths.socket(override: "/run/explicit/control.sock") == "/run/explicit/control.sock")
        try await [UInt8]("invalid".utf8).write(
          toFileAt: FilePath(path), absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
        try #require(try await NodePaths.socket(override: nil) == "/run/environment/control.sock")
        try setSocketTestEnvironment("INDRA_SOCKET", value: nil)
        try await #require(throws: DecodingError.self) { try await NodePaths.socket(override: nil) }
      }
    }
  }
}

private func setSocketTestEnvironment(_ variable: String, value: String?) throws {
  let result = if let value { unsafe setenv(variable, value, 1) } else { unsafe unsetenv(variable) }
  guard result == 0 else { throw IndraError("Failed to set test environment variable \(variable)") }
}

func makeConfiguration(name: String, seeds: [PeerAddress]) -> NodeConfiguration {
  NodeConfiguration(
    id: UUID(), name: name, cluster: "test", storeID: UUID(),
    services: .init(replicaHosting: .client(bootstrapNode: UUID()), blobDirectory: nil, setuDirectory: nil),
    controlSocket: "/unused/control.sock",
    listenHost: "127.0.0.1", advertisedHost: "127.0.0.1",
    port: 0, seeds: seeds, probeIntervalMilliseconds: 100, requestTimeoutMilliseconds: 200)
}
