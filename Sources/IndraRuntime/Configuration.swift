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
}

public enum ReplicaStartup: Codable, Sendable, Equatable {
  case bootstrap
  case join(bootstrapNode: UUID)

  private enum CodingKeys: CodingKey {
    case join, bootstrapNode
  }

  public init(from decoder: any Decoder) throws {
    let value = try decoder.singleValueContainer()
    if let mode = try? value.decode(String.self) {
      guard mode == "bootstrap" else {
        throw DecodingError.dataCorruptedError(
          in: value, debugDescription: "Joining replicas require a bootstrapNode UUID")
      }
      self = .bootstrap
    } else {
      let mode = try decoder.container(keyedBy: CodingKeys.self)
      let join = try mode.nestedContainer(keyedBy: CodingKeys.self, forKey: .join)
      self = .join(bootstrapNode: try join.decode(UUID.self, forKey: .bootstrapNode))
    }
  }

  public func encode(to encoder: any Encoder) throws {
    switch self {
    case .bootstrap:
      var value = encoder.singleValueContainer()
      try value.encode("bootstrap")
    case .join(let bootstrapNode):
      var mode = encoder.container(keyedBy: CodingKeys.self)
      var join = mode.nestedContainer(keyedBy: CodingKeys.self, forKey: .join)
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
  private static let schemaVersion = 2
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
    self.version = Self.schemaVersion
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

  public func validate() throws {
    guard version == Self.schemaVersion else { throw IndraError("Unsupported configuration version") }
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

package enum NodePaths: Sendable {
  package static func configuration(override: String?) async throws -> String {
    if let override { return override }
    return try await base(variable: "XDG_CONFIG_HOME", fallback: "/.config") + "/indra/config.json"
  }

  package static func socket(override: String?) async throws -> String {
    if let socket = override ?? ProcessInfo.processInfo.environment["INDRA_SOCKET"] {
      try validateSocket(socket)
      return socket
    }
    let path = try await configuration(override: nil)
    if try await FileSystem.shared.info(forFileAt: FilePath(path), infoAboutSymbolicLink: true) != nil {
      return try await NodeConfiguration.load(path: path).controlSocket
    }
    return try await defaultSocket()
  }

  package static func defaultSocket() async throws -> String {
    if let runtime = ProcessInfo.processInfo.environment["XDG_RUNTIME_DIR"], runtime.hasPrefix("/") {
      return runtime + "/indra/control.sock"
    }
    return try await base(variable: "XDG_STATE_HOME", fallback: "/.local/state") + "/indra/run/control.sock"
  }

  static func validateSocket(_ path: String) throws {
    guard path.hasPrefix("/"), !path.hasSuffix("/"), !path.utf8.contains(0), path.utf8.count < 104,
      FilePath(path).lastComponent?.kind == .regular
    else { throw IndraError("Control socket requires an absolute file path shorter than 104 bytes") }
  }

  private static func base(variable: String, fallback: String) async throws -> String {
    if let value = ProcessInfo.processInfo.environment[variable], value.hasPrefix("/") { return value }
    return try await FileSystem.shared.homeDirectory.string + fallback
  }
}

private func validHost(_ host: String) -> Bool {
  !host.isEmpty && host.utf8.count <= 253 && !host.contains(where: { $0.isWhitespace || $0 == "/" || $0 == "\0" })
}
