import Configuration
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
  @Test func updateClassifiesConcurrentChangesWhileHoldingTheFileLock() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let path = root.appending("config.json").string
      try await makeConfiguration(name: "before", seeds: []).create(path: path)
      async let first = NodeConfiguration.updateReportingActivation(path: path) { $0.name = "after" }
      async let second = NodeConfiguration.updateReportingActivation(path: path) { $0.name = "after" }
      let changes = try await [first, second]
      #expect(changes.count { $0.activation == .reload } == 1)
      #expect(changes.count { $0.activation == .unchanged } == 1)
      #expect(changes.allSatisfy { $0.configuration.name == "after" })
      let replica = try await NodeConfiguration.updateReportingActivation(path: path) {
        $0.services.replicaHosting = .replica(directory: root.appending("raft").string, startup: .bootstrap)
      }
      #expect(replica.activation == .restart)
    }
  }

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

  @Test func configurationWritesEverySettingAndRequiresEachKey() throws {
    let node = makeConfiguration(name: "configured", seeds: [])
    let encoded = try JSONEncoder().encode(node)
    let fields = try #require(try JSONSerialization.jsonObject(with: encoded) as? [String: Any])
    #expect(fields["version"] as? Int == NodeConfiguration.schemaRevision)
    let services = try #require(fields["services"] as? [String: Any])
    #expect(services["blobDirectory"] is NSNull)
    #expect(services["setuDirectory"] is NSNull)
    #expect(try JSONDecoder().decode(NodeConfiguration.self, from: encoded) == node)
    for required in fields.keys {
      var missing = fields
      missing.removeValue(forKey: required)
      let json = try JSONSerialization.data(withJSONObject: missing)
      do {
        _ = try JSONDecoder().decode(NodeConfiguration.self, from: json)
        Issue.record("Decoded node configuration without \(required)")
      } catch DecodingError.keyNotFound(let key, let context) {
        #expect(key.stringValue == required)
        #expect(context.codingPath.isEmpty)
      }
    }
    for required in services.keys {
      var missing = services
      missing.removeValue(forKey: required)
      var changed = fields
      changed["services"] = missing
      let json = try JSONSerialization.data(withJSONObject: changed)
      do {
        _ = try JSONDecoder().decode(NodeConfiguration.self, from: json)
        Issue.record("Decoded node configuration without services.\(required)")
      } catch DecodingError.keyNotFound(let key, let context) {
        #expect(key.stringValue == required)
        #expect(context.codingPath.map(\.stringValue) == ["services"])
      }
    }
  }

  @Test func configurationRejectsUnsupportedAndMalformedVersions() throws {
    let encoded = try JSONEncoder().encode(makeConfiguration(name: "configured", seeds: []))
    var fields = try #require(try JSONSerialization.jsonObject(with: encoded) as? [String: Any])
    let invalid: [Any] = [0, NodeConfiguration.schemaRevision + 1, -1, "1", false, 0.5, NSNull()]
    for value in invalid {
      fields["version"] = value
      let json = try JSONSerialization.data(withJSONObject: fields)
      #expect(throws: DecodingError.self) { try JSONDecoder().decode(NodeConfiguration.self, from: json) }
    }
  }

  @Test func schemaDiagnosticsPrecedeUnknownAndMissingSettings() throws {
    for json in [
      #"{"version":0,"oldSetting":true}"#, #"{"version":2,"futureSetting":true}"#,
      #"{"version":"1","name":null}"#, #"{"version":null}"#, "{}"
    ] {
      do {
        _ = try JSONDecoder().decode(NodeConfiguration.self, from: Data(json.utf8))
        Issue.record("Accepted an invalid schema")
      } catch DecodingError.dataCorrupted(let context) {
        #expect(context.codingPath.map(\.stringValue) == ["version"])
        #expect(context.debugDescription.contains("expected schema revision \(NodeConfiguration.schemaRevision)"))
      } catch DecodingError.keyNotFound(let key, let context) {
        #expect(key.stringValue == "version")
        #expect(context.debugDescription.contains("expected schema revision \(NodeConfiguration.schemaRevision)"))
      }
    }
  }

  @Test func unknownConfigurationKeysIncludeTheirExactLocation() throws {
    let unknown = "blob.directory"
    func insertingUnknownKey(in object: [String: Any], at path: ArraySlice<String>) throws -> [String: Any] {
      var changed = object
      if let field = path.first {
        let child = try #require(object[field] as? [String: Any])
        changed[field] = try insertingUnknownKey(in: child, at: path.dropFirst())
      } else {
        changed[unknown] = true
      }
      return changed
    }
    let cases: [(ReplicaHosting, [String])] = [
      (.client(bootstrapNode: UUID()), ["services", "raft"]),
      (
        .replica(directory: "/data", startup: .join(bootstrapNode: UUID())),
        ["services", "raft"]
      )
    ]
    for (role, path) in cases {
      var node = makeConfiguration(name: "configured", seeds: [])
      node.services.replicaHosting = role
      let encoded = try JSONEncoder().encode(node)
      let fields = try #require(try JSONSerialization.jsonObject(with: encoded) as? [String: Any])
      for depth in 0...path.count {
        let prefix = path.prefix(depth)
        let changed = try insertingUnknownKey(in: fields, at: prefix)
        let json = try JSONSerialization.data(withJSONObject: changed)
        do {
          _ = try JSONDecoder().decode(NodeConfiguration.self, from: json)
          Issue.record("Decoded unexpected key at \(prefix + [unknown])")
        } catch DecodingError.dataCorrupted(let context) {
          #expect(context.codingPath.map(\.stringValue) == Array(prefix) + [unknown])
          #expect(context.debugDescription.contains(unknown))
        }
      }
    }
  }

  @Test func nodePortRequiresAJSONInteger() throws {
    let encoded = try JSONEncoder().encode(makeConfiguration(name: "configured", seeds: []))
    var fields = try #require(try JSONSerialization.jsonObject(with: encoded) as? [String: Any])
    let invalid: [Any] = [true, "7331", 7331.5]
    for value in invalid {
      fields["port"] = value
      let json = try JSONSerialization.data(withJSONObject: fields)
      #expect(throws: DecodingError.self) { try JSONDecoder().decode(NodeConfiguration.self, from: json) }
    }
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

  @Test(arguments: [#"{"mode":"client"}"#, #"{"mode":"client","bootstrapNode":"invalid"}"#])
  func clientHostingRequiresABootstrapUUID(json: String) {
    #expect(throws: DecodingError.self) {
      try JSONDecoder().decode(ReplicaHosting.self, from: Data(json.utf8))
    }
  }

  @Test(arguments: [
    "{}", #"{"client":{},"replica":{}}"#,
    #"{"mode":"bootstrap"}"#, #"{"mode":"join","directory":"/data"}"#,
    #"{"mode":"unknown"}"#, #"{"mode":null}"#,
    #"{"mode":"bootstrap","directory":"/data","bootstrapNode":null}"#,
    #"{"mode":"client","directory":null}"#,
    #"{"mode":"join","directory":"/data","bootstrapNode":"invalid"}"#,
    #"{"mode":"bootstrap","directory":"/data","startup":"bootstrap"}"#
  ])
  func hostingRequiresOneRoleAndAllItsSettings(json: String) {
    #expect(throws: DecodingError.self) { try JSONDecoder().decode(ReplicaHosting.self, from: Data(json.utf8)) }
  }

  @Test func raftModesUseFlatSettingsAndRoundTrip() throws {
    let bootstrap = UUID()
    let cases: [(ReplicaHosting, String, Set<String>)] = [
      (.client(bootstrapNode: bootstrap), "client", ["mode", "bootstrapNode"]),
      (.replica(directory: "/data", startup: .bootstrap), "bootstrap", ["mode", "directory"]),
      (
        .replica(directory: "/data", startup: .join(bootstrapNode: bootstrap)), "join",
        ["mode", "directory", "bootstrapNode"]
      )
    ]
    for (hosting, mode, keys) in cases {
      var node = makeConfiguration(name: "flat", seeds: [])
      node.services.replicaHosting = hosting
      let encoded = try JSONEncoder().encode(node)
      let fields = try #require(try JSONSerialization.jsonObject(with: encoded) as? [String: Any])
      let services = try #require(fields["services"] as? [String: Any])
      #expect(services["replicaHosting"] == nil)
      let raft = try #require(services["raft"] as? [String: Any])
      #expect(Set(raft.keys) == keys)
      #expect(raft["mode"] as? String == mode)
      #expect(try JSONDecoder().decode(NodeConfiguration.self, from: encoded) == node)
    }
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

  @Test func clientSocketPrecedenceRequiresAConfiguredSocket() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      var environment = ["XDG_CONFIG_HOME": root.string, "XDG_RUNTIME_DIR": "/run/user/test"]
      let paths = NodePaths(environment: .init(environmentVariables: environment))
      let path = try await paths.configuration(override: nil)
      #expect(try await paths.defaultSocket() == "/run/user/test/indra/control.sock")
      await #expect(throws: FileSystemError.self) { try await paths.socket(override: nil) }
      var configuration = makeConfiguration(name: "default", seeds: [])
      configuration.controlSocket = "/run/configured/control.sock"
      try await configuration.create(path: path)
      #expect(try await paths.socket(override: nil) == configuration.controlSocket)

      environment["INDRA_SOCKET"] = "/run/environment/control.sock"
      let overridden = NodePaths(environment: .init(environmentVariables: environment))
      #expect(try await overridden.socket(override: nil) == "/run/environment/control.sock")
      #expect(try await overridden.socket(override: "/run/explicit/control.sock") == "/run/explicit/control.sock")
      try await [UInt8]("invalid".utf8).write(
        toFileAt: FilePath(path), absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
      #expect(try await overridden.socket(override: nil) == "/run/environment/control.sock")
      await #expect(throws: DecodingError.self) { try await paths.socket(override: nil) }
    }
  }

  @Test func relativeConfigurationPathsBindToTheWorkingDirectory() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      _ = try await #require(processExitsWith: .success) { [configHome = root.string as String] in
        let changedDirectory = unsafe chdir(configHome)
        try #require(changedDirectory == 0)
        let relative = "indra/config.json"
        let expectedPath = try await FileSystem.shared.currentWorkingDirectory.appending(relative).string
        let created = try await makeConfiguration(name: "relative", seeds: []).create(path: relative)
        let loaded = try await NodeConfigurationFile(loading: relative)
        try #require(created.path == expectedPath && loaded.path == expectedPath)
        try #require(loaded.configuration == created.configuration)
      }
    }
  }
}

func makeConfiguration(name: String, seeds: [PeerAddress]) -> NodeConfiguration {
  NodeConfiguration(
    id: UUID(), name: name, cluster: "test", storeID: UUID(),
    services: .init(replicaHosting: .client(bootstrapNode: UUID()), blobDirectory: nil, setuDirectory: nil),
    controlSocket: "/unused/control.sock",
    listenHost: "127.0.0.1", advertisedHost: "127.0.0.1",
    port: 0, seeds: seeds, probeIntervalMilliseconds: 100, requestTimeoutMilliseconds: 200)
}
