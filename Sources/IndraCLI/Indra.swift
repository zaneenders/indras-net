import ArgumentParser
import Foundation
import IndraHealth
import IndraMonitor
import IndraNode
import IndraRaft
import IndraSetu
import TCPActorSystem
import UnixSignals

@main
struct Indra: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    commandName: "indra", abstract: "Discover and communicate with Indra nodes.",
    version: BuildIdentity.current.summary,
    subcommands: [
      Initialize.self, Configure.self, Config.self, Daemon.self, Status.self, Nodes.self, Monitor.self, Services.self,
      Health.self, Ping.self, Join.self, Retire.self, Reload.self, Upgrade.self, SetuCommand.self, BlobCommand.self,
      RaftCommand.self, JobsCommand.self
    ])
}

struct LocalOptions: ParsableArguments {
  @Option(help: "Private daemon control socket (or INDRA_SOCKET).") var socket: String?
  @Flag(help: "Print JSON.") var json = false

  func controlSocket() async throws -> String { try await NodePaths.current.socket(override: socket) }
}

struct NodeSettings: ParsableArguments, Sendable {
  typealias Edit = @Sendable (inout NodeConfiguration) -> Void

  @Option(help: "Node name.") var name: String?
  @Option(help: "Address to bind.") var listenHost: String?
  @Option(help: "Address other nodes can reach.") var advertisedHost: String?
  @Option(help: "TCP port.") var port: Int?
  @Option(help: "Absolute path for this daemon's private control socket.") var socket: String?
  @Option(help: "Seed host:port. Repeat to supply the complete seed list.", transform: PeerAddress.init(_:))
  var seed: [PeerAddress] = []
  @Option(help: "SWIM probe interval in milliseconds.") var probeIntervalMilliseconds: Int?
  @Option(help: "SWIM request timeout in milliseconds.") var requestTimeoutMilliseconds: Int?
  @Option(help: "Absolute directory for immutable blobs on this node.") var blobDirectory: String?
  @Option(help: "Absolute directory for files shared through Setu.") var setuDirectory: String?

  var edits: [Edit] {
    var edits: [Edit] = []
    if let name { edits.append { $0.name = name } }
    if let listenHost { edits.append { $0.listenHost = listenHost } }
    if let advertisedHost { edits.append { $0.advertisedHost = advertisedHost } }
    if let port { edits.append { $0.port = port } }
    if let socket { edits.append { $0.controlSocket = socket } }
    if !seed.isEmpty { edits.append { [seed] in $0.seeds = seed } }
    if let probeIntervalMilliseconds { edits.append { $0.probeIntervalMilliseconds = probeIntervalMilliseconds } }
    if let requestTimeoutMilliseconds { edits.append { $0.requestTimeoutMilliseconds = requestTimeoutMilliseconds } }
    if let blobDirectory { edits.append { $0.services.blobDirectory = blobDirectory } }
    if let setuDirectory { edits.append { $0.services.setuDirectory = setuDirectory } }
    return edits
  }
}

private func parseUUID(_ text: String) throws -> UUID {
  guard let id = UUID(uuidString: text) else { throw ValidationError("Expected a UUID") }
  return id
}

struct Initialize: AsyncParsableCommand {
  enum ReplicaMode: String, CaseIterable, ExpressibleByArgument, Sendable { case bootstrap, join }

  static let configuration = CommandConfiguration(commandName: "init", abstract: "Create a node configuration.")
  @Option(help: "Configuration file.") var config: String?
  @OptionGroup var settings: NodeSettings
  @Option(
    name: .customLong("node-id"), help: "Existing node UUID to provision. Omit to generate a new identity.",
    transform: parseUUID)
  var nodeID: UUID?
  @Option(help: "Cluster name.") var cluster = "indra"
  @Option(
    name: .customLong("store-id"), help: "UUID shared by all clients and replicas of this store.", transform: parseUUID)
  var storeID: UUID
  @Option(help: "Original bootstrap node UUID for a client or joining replica.", transform: parseUUID)
  var bootstrapNode: UUID?
  @Option(help: "Existing absolute directory for a local store replica.") var replicaDirectory: String?
  @Option(help: "Replica startup mode.") var replicaStartup: ReplicaMode?

  func run() async throws {
    let hosting: ReplicaHosting
    switch (replicaDirectory, replicaStartup) {
    case (nil, nil):
      hosting = .client(bootstrapNode: try requiredBootstrapNode())
    case (let directory?, .join):
      hosting = .replica(directory: directory, startup: .join(bootstrapNode: try requiredBootstrapNode()))
    case (let directory?, .bootstrap):
      guard bootstrapNode == nil else {
        throw ValidationError("--bootstrap-node applies only to clients and joining replicas")
      }
      hosting = .replica(directory: directory, startup: .bootstrap)
    default:
      throw ValidationError("Specify both --replica-directory and --replica-startup for a replica")
    }
    let paths = NodePaths.current
    let controlSocket = if let socket = settings.socket { socket } else { try await paths.defaultSocket() }
    var configuration = NodeConfiguration(
      id: nodeID ?? UUID(), name: ProcessInfo.processInfo.hostName, cluster: cluster, storeID: storeID,
      services: NodeServicesConfiguration(replicaHosting: hosting, blobDirectory: nil, setuDirectory: nil),
      controlSocket: controlSocket, listenHost: "127.0.0.1", advertisedHost: "127.0.0.1", port: 7331,
      seeds: [], probeIntervalMilliseconds: 3000, requestTimeoutMilliseconds: 2000)
    for edit in settings.edits { edit(&configuration) }
    let config = try await paths.configuration(override: config)
    try await configuration.create(path: config)
    print("Created \(config)")
  }

  private func requiredBootstrapNode() throws -> UUID {
    guard let bootstrapNode else {
      throw ValidationError("Specify the store's original bootstrap node UUID with --bootstrap-node")
    }
    return bootstrapNode
  }
}

struct Configure: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Edit settings in an existing node configuration.")
  @Option(help: "Configuration file.") var config: String?
  @OptionGroup var settings: NodeSettings
  @Flag(help: "Disable blob hosting on this node.") var disableBlob = false
  @Flag(help: "Disable Setu file sharing on this node.") var disableSetu = false
  @Flag(help: "Remove all seed addresses.") var clearSeeds = false

  func run() async throws {
    guard settings.blobDirectory == nil || !disableBlob else {
      throw ValidationError("Choose --blob-directory or --disable-blob")
    }
    guard settings.setuDirectory == nil || !disableSetu else {
      throw ValidationError("Choose --setu-directory or --disable-setu")
    }
    guard settings.seed.isEmpty || !clearSeeds else { throw ValidationError("Choose --seed or --clear-seeds") }
    var edits = settings.edits
    if disableBlob { edits.append { $0.services.blobDirectory = nil } }
    if disableSetu { edits.append { $0.services.setuDirectory = nil } }
    if clearSeeds { edits.append { $0.seeds = [] } }
    guard !edits.isEmpty else { throw ValidationError("Specify a setting to change") }
    let path = try await NodePaths.current.configuration(override: config)
    let update = try await NodeConfiguration.updateReportingActivation(path: path) { [edits] configuration in
      for edit in edits { edit(&configuration) }
    }
    switch update.activation {
    case .unchanged:
      print("No changes to \(path).")
    case .reload:
      let socket = update.configuration.controlSocket.replacingOccurrences(of: "'", with: "'\\''")
      print("Saved \(path). Apply this change with indra reload --socket '\(socket)'.")
    case .restart:
      print("Saved \(path). This change requires a daemon restart.")
    }
  }
}

struct Daemon: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Run the node in the foreground for launchd/systemd.")
  @Option(help: "Configuration file.") var config: String?

  func run() async throws {
    let config = try await NodePaths.current.configuration(override: config)
    let source = try await NodeConfigurationFile(loading: config)
    let signals = await UnixSignalsSequence(trapping: [.sigint, .sigterm])
    do {
      try await withThrowingTaskGroup(of: Void.self) { tasks in
        tasks.addTask {
          try await runNode(configuration: source, services: [BlobCommand.install]) { node in
            print(
              "indra \(node.name) ready at \(node.address.host):\(node.address.port); control: \(source.configuration.controlSocket)"
            )
          }
        }
        tasks.addTask {
          for await _ in signals { return }
        }
        defer { tasks.cancelAll() }
        _ = try await tasks.next()
      }
    } catch is CancellationError {}
  }
}

struct Status: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Show the local node and configuration health.")
  @OptionGroup var options: LocalOptions

  func run() async throws {
    guard
      case .status(let status) = try await NodeControl.request(
        .status, socket: options.controlSocket(), timeout: .seconds(65))
    else {
      throw IndraError("Unexpected daemon response")
    }
    try printStatus(status, json: options.json)
  }
}

struct Nodes: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "List cluster members and their SWIM states.")
  @OptionGroup var options: LocalOptions

  func run() async throws {
    guard
      case .status(let status) = try await NodeControl.request(
        .status, socket: options.controlSocket(), timeout: .seconds(65))
    else {
      throw IndraError("Unexpected daemon response")
    }
    if options.json {
      try printJSON(status)
      return
    }
    print("ID  NAME  ADDRESS  MEMBERSHIP  BUILD")
    print(
      "\(status.node.id)  \(status.node.name)  \(status.node.endpoint.host):\(status.node.endpoint.port)  local  \(status.node.build?.summary ?? "unknown")"
    )
    for member in status.members {
      let node = member.node
      let address = PeerAddress(host: node.endpoint.host, port: node.endpoint.port)
      print("\(node.id)  \(node.name)  \(address)  \(member.state.rawValue)  \(node.build?.summary ?? "unknown")")
    }
  }
}

struct Monitor: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Monitor live SWIM membership and probe traffic.")
  @OptionGroup var options: LocalOptions

  func run() async throws {
    let socket = try await options.controlSocket()
    if options.json {
      try await printJSON(MonitorReport.read(socket: socket))
    } else {
      try await runMonitor(socket: socket)
    }
  }
}

struct Services: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "List available actors and their hosting nodes.")
  @OptionGroup var options: LocalOptions

  func run() async throws {
    guard
      case .services(let services) = try await NodeControl.request(
        .services, socket: options.controlSocket(), timeout: .seconds(65))
    else {
      throw IndraError("Unexpected daemon response")
    }
    if options.json {
      try printJSON(services)
      return
    }
    print("KEY  TYPE  NODE  ADDRESS  ACTOR")
    for service in services {
      let registration = service.registration
      let endpoint = registration.address.endpoint
      let address = PeerAddress(host: endpoint.host, port: endpoint.port)
      print(
        "\(registration.key)  \(registration.actorType)  \(service.node.name)  \(address)  \(registration.address.id)")
    }
  }
}

struct Health: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Check daemon uptime and free disk space across the cluster.")
  @OptionGroup var options: LocalOptions

  func run() async throws {
    let reports = try await NodeControl.query(
      HealthService.key.name, returning: HealthMetrics.self, socket: options.controlSocket(),
      timeout: .seconds(65))
    if options.json {
      try printJSON(reports)
      return
    }
    print("NAME  ADDRESS  HEALTH")
    for report in reports {
      let node = report.node
      let address = PeerAddress(host: node.endpoint.host, port: node.endpoint.port)
      let summary: String
      switch report.outcome {
      case .responded(let metrics):
        let uptime = Duration.seconds(metrics.uptimeSeconds).formatted(
          .units(allowed: [.days, .hours, .minutes, .seconds], width: .abbreviated, maximumUnitCount: 2))
        let space = metrics.freeDiskBytes.formatted(.byteCount(style: .file))
        summary = "\(uptime) up, \(space) free"
      case .timedOut: summary = "Timed out"
      case .unreachable: summary = "Unreachable"
      case .unavailable: summary = "No health service advertised"
      case .failed(let message): summary = "Failed (\(message))"
      }
      print("\(node.name)  \(address)  \(summary)")
    }
  }
}

struct Ping: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Ping a node by name, UUID, or host:port.")
  @OptionGroup var options: LocalOptions
  @Argument var target: String

  func run() async throws {
    try printPong(
      try await NodeControl.request(
        .ping(target), socket: options.controlSocket(), timeout: .seconds(65)), json: options.json)
  }
}

struct Join: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Save a seed in the config and register with it.")
  @OptionGroup var options: LocalOptions
  @Argument(transform: PeerAddress.init(_:)) var address: PeerAddress

  func run() async throws {
    try printPong(
      try await NodeControl.request(
        .join(address), socket: options.controlSocket(), timeout: .seconds(65)),
      json: options.json)
  }
}

struct Retire: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Permanently retire unreachable peer UUIDs. Peers in this cluster and store learn them through SWIM.")
  @OptionGroup var options: LocalOptions
  @Argument(help: "Remote node UUIDs to retire.", transform: parseUUID) var ids: [UUID]

  func run() async throws {
    guard
      case .status(let status) = try await NodeControl.request(
        .retire(Set(ids)), socket: options.controlSocket(), timeout: .seconds(65))
    else { throw IndraError("Unexpected daemon response") }
    try printStatus(status, json: options.json)
  }
}

struct Reload: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Validate and reload the daemon configuration now.")
  @OptionGroup var options: LocalOptions

  func run() async throws {
    guard
      case .status(let status) = try await NodeControl.request(
        .reload, socket: options.controlSocket(), timeout: .seconds(65))
    else {
      throw IndraError("Unexpected daemon response")
    }
    try printStatus(status, json: options.json)
  }
}

func printJSON<Value: Encodable>(_ value: Value) throws {
  let encoder = JSONEncoder()
  encoder.outputFormatting = [.prettyPrinted, .sortedKeys, .withoutEscapingSlashes]
  print(String(decoding: try encoder.encode(value), as: UTF8.self))
}

private func printStatus(_ status: NodeStatus, json: Bool) throws {
  if json {
    try printJSON(status)
    return
  }
  print("\(status.node.name) (\(status.node.id)) cluster=\(status.cluster)")
  print("Build: \(status.node.build?.summary ?? "unknown")")
  print("Address: \(PeerAddress(host: status.node.endpoint.host, port: status.node.endpoint.port))")
  print("Peers: \(status.members.count); seeds: \(status.seeds.map(\.description).joined(separator: ", "))")
  if let ids = status.retiredIDs { print("Retired peers: \(ids.count)") }
  if let error = status.configurationError { print("Configuration: \(error)") }
  for (address, error) in status.discoveryErrors.sorted(by: { $0.key < $1.key }) {
    print("Discovery \(address): \(error)")
  }
}

private func printPong(_ reply: ControlReply, json: Bool) throws {
  guard case .pong(let pong) = reply else { throw IndraError("Unexpected daemon response") }
  if json {
    try printJSON(pong)
    return
  }
  let address = PeerAddress(host: pong.node.endpoint.host, port: pong.node.endpoint.port)
  print(
    "pong \(pong.node.name) (\(pong.node.id)) at \(address) \(pong.milliseconds.formatted(.number.precision(.fractionLength(2)))) ms"
  )
}
