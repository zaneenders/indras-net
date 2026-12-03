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

public struct NodeConfiguration: Codable, Sendable, Equatable {
  public var version: Int
  public var id: UUID
  public var name: String
  public var cluster: String
  public var storeID: UUID
  public var replicaHosting: ReplicaHosting
  public var listenHost: String
  public var advertisedHost: String
  public var port: Int
  public var seeds: [PeerAddress]
  public var probeIntervalMilliseconds: Int
  public var requestTimeoutMilliseconds: Int

  public init(
    version: Int, id: UUID, name: String, cluster: String, storeID: UUID, replicaHosting: ReplicaHosting,
    listenHost: String, advertisedHost: String,
    port: Int, seeds: [PeerAddress], probeIntervalMilliseconds: Int, requestTimeoutMilliseconds: Int
  ) {
    self.version = version
    self.id = id
    self.name = name
    self.cluster = cluster
    self.storeID = storeID
    self.replicaHosting = replicaHosting
    self.listenHost = listenHost
    self.advertisedHost = advertisedHost
    self.port = port
    self.seeds = seeds
    self.probeIntervalMilliseconds = probeIntervalMilliseconds
    self.requestTimeoutMilliseconds = requestTimeoutMilliseconds
  }

  public func validate() throws {
    guard version == 1 else { throw IndraError("Unsupported configuration version") }
    if case .replica(let directory, _) = replicaHosting {
      guard directory.hasPrefix("/"), !directory.utf8.contains(0) else {
        throw IndraError("Specify an absolute replica directory")
      }
    }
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
    let configuration = try await readNodeJSON(Self.self, from: path)
    try configuration.validate()
    return configuration
  }

  public func save(path: String, overwrite: Bool) async throws {
    try validate()
    try await writeNodeJSON(self, to: path, overwrite: overwrite)
  }

  func canReload(_ other: Self) -> Bool {
    version == other.version && id == other.id && cluster == other.cluster && listenHost == other.listenHost
      && storeID == other.storeID && replicaHosting == other.replicaHosting
      && advertisedHost == other.advertisedHost && port == other.port
      && probeIntervalMilliseconds == other.probeIntervalMilliseconds
      && requestTimeoutMilliseconds == other.requestTimeoutMilliseconds
  }
}

package enum NodePaths: Sendable {
  package static func configuration(override: String?) async throws -> String {
    if let override { return override }
    return try await base(variable: "XDG_CONFIG_HOME", fallback: "/.config") + "/indra/config.json"
  }

  package static func socket(override: String?) async throws -> String {
    if let override { return override }
    let environment = ProcessInfo.processInfo.environment
    if let configured = environment["INDRA_SOCKET"], configured.hasPrefix("/") { return configured }
    if let runtime = environment["XDG_RUNTIME_DIR"], runtime.hasPrefix("/") {
      return runtime + "/indra/control.sock"
    }
    return try await base(variable: "XDG_STATE_HOME", fallback: "/.local/state") + "/indra/run/control.sock"
  }

  private static func base(variable: String, fallback: String) async throws -> String {
    if let value = ProcessInfo.processInfo.environment[variable], value.hasPrefix("/") { return value }
    return try await FileSystem.shared.homeDirectory.string + fallback
  }
}

private func validHost(_ host: String) -> Bool {
  !host.isEmpty && host.utf8.count <= 253 && !host.contains(where: { $0.isWhitespace || $0 == "/" || $0 == "\0" })
}
