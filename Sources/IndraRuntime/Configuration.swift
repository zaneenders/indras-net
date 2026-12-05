import Configuration
public import Foundation
import _NIOFileSystem

public struct IndraError: Error, Codable, Sendable, CustomStringConvertible {
  public let description: String

  public init(_ description: String) { self.description = description }
}

public struct PeerAddress: Codable, Hashable, Sendable, CustomStringConvertible {
  public let host: String
  public let port: Int

  public init(host: String, port: Int) {
    self.host = host
    self.port = port
  }

  public init(_ text: String) throws {
    guard let separator = text.lastIndex(of: ":"), let port = Int(text[text.index(after: separator)...]) else {
      throw IndraError("Use host:port or [IPv6]:port for a peer address")
    }
    let host = String(text[..<separator])
    self.host = host.hasPrefix("[") && host.hasSuffix("]") ? String(host.dropFirst().dropLast()) : host
    self.port = port
    try validate()
  }

  public init(from decoder: any Decoder) throws {
    try self.init(decoder.singleValueContainer().decode(String.self))
  }

  public func encode(to encoder: any Encoder) throws {
    var container = encoder.singleValueContainer()
    try container.encode(description)
  }

  public var description: String { host.contains(":") ? "[\(host)]:\(port)" : "\(host):\(port)" }

  func validate() throws {
    guard validHost(host), !["0.0.0.0", "::"].contains(host), (1...65535).contains(port) else {
      throw IndraError("Peers require a reachable host and a port from 1 through 65535")
    }
  }
}

public enum ReplicaHosting: Codable, Sendable, Equatable {
  case client(bootstrapNode: UUID)
  case replica(directory: String, startup: ReplicaStartup)

  public init(from decoder: any Decoder) throws {
    let roles = try decoder.configurationContainer(keyedBy: CodingKeys.self)
    guard roles.allKeys.count == 1, let role = roles.allKeys.first else {
      throw DecodingError.dataCorrupted(
        .init(codingPath: decoder.codingPath, debugDescription: "Specify exactly one of client or replica"))
    }
    let payload = try roles.superDecoder(forKey: role)
    switch role {
    case .client:
      let client = try payload.configurationContainer(keyedBy: ClientCodingKeys.self)
      self = .client(bootstrapNode: try client.decode(UUID.self, forKey: .bootstrapNode))
    case .replica:
      let replica = try payload.configurationContainer(keyedBy: ReplicaCodingKeys.self)
      self = .replica(
        directory: try replica.decode(String.self, forKey: .directory),
        startup: try replica.decode(ReplicaStartup.self, forKey: .startup))
    }
  }
}

public enum ReplicaStartup: Codable, Sendable, Equatable {
  case bootstrap
  case join(bootstrapNode: UUID)

  private enum ModeKey: CodingKey { case join }
  private enum JoinKey: CodingKey { case bootstrapNode }

  public init(from decoder: any Decoder) throws {
    let value = try decoder.singleValueContainer()
    if let mode = try? value.decode(String.self) {
      guard mode == "bootstrap" else {
        throw DecodingError.dataCorruptedError(
          in: value, debugDescription: "Joining replicas require a bootstrapNode UUID")
      }
      self = .bootstrap
    } else {
      let mode = try decoder.configurationContainer(keyedBy: ModeKey.self)
      let payload = try mode.superDecoder(forKey: .join)
      let join = try payload.configurationContainer(keyedBy: JoinKey.self)
      self = .join(bootstrapNode: try join.decode(UUID.self, forKey: .bootstrapNode))
    }
  }

  public func encode(to encoder: any Encoder) throws {
    switch self {
    case .bootstrap:
      var value = encoder.singleValueContainer()
      try value.encode("bootstrap")
    case .join(let bootstrapNode):
      var mode = encoder.container(keyedBy: ModeKey.self)
      var join = mode.nestedContainer(keyedBy: JoinKey.self, forKey: .join)
      try join.encode(bootstrapNode, forKey: .bootstrapNode)
    }
  }
}

public struct NodeServicesConfiguration: Codable, Sendable, Equatable {
  public var replicaHosting: ReplicaHosting
  public var blobDirectory: String?
  public var setuDirectory: String?

  public init(replicaHosting: ReplicaHosting, blobDirectory: String?, setuDirectory: String?) {
    self.replicaHosting = replicaHosting
    self.blobDirectory = blobDirectory
    self.setuDirectory = setuDirectory
  }

  private enum CodingKeys: CodingKey { case replicaHosting, blobDirectory, setuDirectory }

  public init(from decoder: any Decoder) throws {
    let fields = try decoder.configurationContainer(keyedBy: CodingKeys.self)
    replicaHosting = try fields.decode(ReplicaHosting.self, forKey: .replicaHosting)
    blobDirectory = try fields.decode(String?.self, forKey: .blobDirectory)
    setuDirectory = try fields.decode(String?.self, forKey: .setuDirectory)
  }

  public func encode(to encoder: any Encoder) throws {
    var fields = encoder.container(keyedBy: CodingKeys.self)
    try fields.encode(replicaHosting, forKey: .replicaHosting)
    try fields.encode(blobDirectory, forKey: .blobDirectory)
    try fields.encode(setuDirectory, forKey: .setuDirectory)
  }

  fileprivate func validate() throws {
    if case .replica(let directory, _) = replicaHosting { try Self.validateDirectory(directory, service: "replica") }
    if let blobDirectory { try Self.validateDirectory(blobDirectory, service: "blob") }
    if let setuDirectory { try Self.validateDirectory(setuDirectory, service: "Setu") }
  }

  private static func validateDirectory(_ directory: String, service: String) throws {
    guard directory.hasPrefix("/"), !directory.utf8.contains(0) else {
      throw IndraError("Specify an absolute \(service) directory")
    }
  }
}

public struct NodeConfiguration: Codable, Sendable, Equatable {
  public let version: Int
  public var id: UUID
  public var name: String
  public var cluster: String
  public var storeID: UUID
  public var services: NodeServicesConfiguration
  public var controlSocket: String
  public var listenHost: String
  public var advertisedHost: String
  public var port: Int
  public var seeds: [PeerAddress]
  public var probeIntervalMilliseconds: Int
  public var requestTimeoutMilliseconds: Int

  public init(
    id: UUID, name: String, cluster: String, storeID: UUID, services: NodeServicesConfiguration,
    controlSocket: String,
    listenHost: String, advertisedHost: String,
    port: Int, seeds: [PeerAddress], probeIntervalMilliseconds: Int, requestTimeoutMilliseconds: Int
  ) {
    self.version = BuildIdentity.releaseMajorVersion
    self.id = id
    self.name = name
    self.cluster = cluster
    self.storeID = storeID
    self.services = services
    self.controlSocket = controlSocket
    self.listenHost = listenHost
    self.advertisedHost = advertisedHost
    self.port = port
    self.seeds = seeds
    self.probeIntervalMilliseconds = probeIntervalMilliseconds
    self.requestTimeoutMilliseconds = requestTimeoutMilliseconds
  }

  public init(from decoder: any Decoder) throws {
    let fields = try decoder.configurationContainer(keyedBy: CodingKeys.self)
    version = try fields.decode(Int.self, forKey: .version)
    guard version == BuildIdentity.releaseMajorVersion else {
      throw DecodingError.dataCorruptedError(
        forKey: .version, in: fields,
        debugDescription: "Unsupported configuration version \(version), expected \(BuildIdentity.releaseMajorVersion)")
    }
    id = try fields.decode(UUID.self, forKey: .id)
    name = try fields.decode(String.self, forKey: .name)
    cluster = try fields.decode(String.self, forKey: .cluster)
    storeID = try fields.decode(UUID.self, forKey: .storeID)
    services = try fields.decode(NodeServicesConfiguration.self, forKey: .services)
    controlSocket = try fields.decode(String.self, forKey: .controlSocket)
    listenHost = try fields.decode(String.self, forKey: .listenHost)
    advertisedHost = try fields.decode(String.self, forKey: .advertisedHost)
    port = try fields.decode(Int.self, forKey: .port)
    seeds = try fields.decode([PeerAddress].self, forKey: .seeds)
    probeIntervalMilliseconds = try fields.decode(Int.self, forKey: .probeIntervalMilliseconds)
    requestTimeoutMilliseconds = try fields.decode(Int.self, forKey: .requestTimeoutMilliseconds)
  }

  public func validate() throws {
    try services.validate()
    try NodePaths.validateSocket(controlSocket)
    guard !name.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
      !cluster.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
      name.utf8.count <= 128, cluster.utf8.count <= 128
    else { throw IndraError("Node name and cluster must contain 1...128 bytes") }
    guard validHost(listenHost), validHost(advertisedHost), !["0.0.0.0", "::"].contains(advertisedHost),
      (0...65535).contains(port)
    else { throw IndraError("Supply valid listen/advertised hosts and a port from 0 through 65535") }
    guard (100...3_600_000).contains(probeIntervalMilliseconds),
      (50...30_000).contains(requestTimeoutMilliseconds), seeds.count <= 256,
      Set(seeds).count == seeds.count
    else { throw IndraError("Invalid intervals or seed list (maximum 256 unique seeds)") }
    for seed in seeds { try seed.validate() }
  }

  public static func load(path: String) async throws -> Self {
    try await NodeConfigurationFile(loading: path).configuration
  }

  @discardableResult
  public func create(path: String) async throws -> NodeConfigurationFile {
    try validate()
    let path = try await NodeConfigurationFile.absoluteFilePath(path).string
    try await writeNodeJSON(self, to: path, overwrite: false)
    return NodeConfigurationFile(configuration: self, path: path)
  }

  @discardableResult
  public static func update(path: String, edit: @Sendable (inout Self) throws -> Void) async throws -> Self {
    let file = try await NodeConfigurationFile.absoluteFilePath(path)
    // Publishing a replacement changes the file's inode. Its parent stays locked across read, edit, and publication.
    return try await withDirectoryLock(at: file.removingLastComponent()) {
      let previous = try await Self.load(path: file.string)
      var next = previous
      try edit(&next)
      guard next != previous else { return previous }
      guard next.id == previous.id, next.cluster == previous.cluster, next.storeID == previous.storeID else {
        throw IndraError("The node ID, cluster and store ID are fixed at creation")
      }
      try next.validate()
      try Task.checkCancellation()
      try await writeNodeJSON(next, to: file.string, overwrite: true)
      return next
    }
  }

  func canReload(_ other: Self) -> Bool {
    var reloaded = self
    reloaded.name = other.name
    reloaded.seeds = other.seeds
    return reloaded == other
  }
}

private struct ConfigurationField: CodingKey {
  let stringValue: String
  init(stringValue: String) { self.stringValue = stringValue }
  var intValue: Int? { nil }
  init?(intValue: Int) { return nil }
}

extension Decoder {
  fileprivate func configurationContainer<Key: CodingKey>(keyedBy type: Key.Type) throws -> KeyedDecodingContainer<Key>
  {
    // A typed container hides unknown names. Inspect every original key before decoding the fields.
    let fields = try container(keyedBy: ConfigurationField.self)
    if let unexpected = fields.allKeys.first(where: { Key(stringValue: $0.stringValue) == nil }) {
      throw DecodingError.dataCorruptedError(
        forKey: unexpected, in: fields, debugDescription: "Unexpected configuration key '\(unexpected.stringValue)'")
    }
    return try container(keyedBy: type)
  }
}

public struct NodeConfigurationFile: Sendable {
  public let configuration: NodeConfiguration
  package let path: String

  public init(loading path: String) async throws {
    let path = try await Self.absoluteFilePath(path).string
    let configuration = try await readNodeJSON(NodeConfiguration.self, from: path, followFinalSymlink: false)
    try configuration.validate()
    self.init(configuration: configuration, path: path)
  }

  fileprivate init(configuration: NodeConfiguration, path: String) {
    self.configuration = configuration
    self.path = path
  }

  static func absoluteFilePath(_ path: String) async throws -> FilePath {
    guard !path.utf8.contains(0), !path.hasSuffix("/"), FilePath(path).lastComponent?.kind == .regular else {
      throw IndraError("Expected a configuration file path")
    }
    return try await absolutePath(FilePath(path))
  }
}

package struct NodePaths: Sendable {
  let environment: EnvironmentVariablesProvider

  package static var current: Self { Self(environment: EnvironmentVariablesProvider()) }

  package func configuration(override: String?) async throws -> String {
    if let override { return override }
    return try await base(variable: "XDG_CONFIG_HOME", fallback: "/.config") + "/indra/config.json"
  }

  package func explicitSocket(override: String?) throws -> String? {
    guard let socket = try override ?? environment.environmentValue(forName: "INDRA_SOCKET") else { return nil }
    try Self.validateSocket(socket)
    return socket
  }

  package func socket(override: String?) async throws -> String {
    if let socket = try explicitSocket(override: override) { return socket }
    let path = try await configuration(override: nil)
    return try await NodeConfiguration.load(path: path).controlSocket
  }

  package func defaultSocket() async throws -> String {
    if let runtime = try environment.environmentValue(forName: "XDG_RUNTIME_DIR"), runtime.hasPrefix("/") {
      return runtime + "/indra/control.sock"
    }
    return try await base(variable: "XDG_STATE_HOME", fallback: "/.local/state") + "/indra/run/control.sock"
  }

  static func validateSocket(_ path: String) throws {
    guard path.hasPrefix("/"), !path.hasSuffix("/"), !path.utf8.contains(0), path.utf8.count < 104,
      FilePath(path).lastComponent?.kind == .regular
    else { throw IndraError("Control socket requires an absolute file path shorter than 104 bytes") }
  }

  private func base(variable: String, fallback: String) async throws -> String {
    if let value = try environment.environmentValue(forName: variable), value.hasPrefix("/") { return value }
    return try await FileSystem.shared.homeDirectory.string + fallback
  }
}

private func validHost(_ host: String) -> Bool {
  !host.isEmpty && host.utf8.count <= 253 && !host.contains(where: { $0.isWhitespace || $0 == "/" || $0 == "\0" })
}
