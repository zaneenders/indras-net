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
      Initialize.self, Configure.self, Daemon.self, Status.self, Nodes.self, Monitor.self, Services.self, Health.self,
      Ping.self,
      Join.self, Reload.self, SetuCommand.self, BlobCommand.self, RaftCommand.self, JobsCommand.self
    ])
}

struct LocalOptions: ParsableArguments {
  @Option(help: "Private daemon control socket (or INDRA_SOCKET).") var socket: String?
  @Flag(help: "Print JSON.") var json = false
}

struct NodeSettings: ParsableArguments, Sendable {
  @Option(help: "Node name.") var name: String?
  @Option(help: "Address to bind.") var listenHost: String?
  @Option(help: "Address other nodes can reach.") var advertisedHost: String?
  @Option(help: "TCP port.") var port: Int?
  @Option(help: "Absolute path for this daemon's private control socket.") var socket: String?
  @Option(help: "Seed host:port. Repeat to supply the complete seed list.") var seed: [String] = []
  @Option(help: "SWIM probe interval in milliseconds.") var probeIntervalMilliseconds: Int?
  @Option(help: "SWIM request timeout in milliseconds.") var requestTimeoutMilliseconds: Int?
  @Option(help: "Absolute directory for immutable blobs on this node.") var blobDirectory: String?
  @Option(help: "Absolute directory for files shared through Setu.") var setuDirectory: String?

  var isEmpty: Bool {
    name == nil && listenHost == nil && advertisedHost == nil && port == nil && socket == nil && seed.isEmpty
      && probeIntervalMilliseconds == nil && requestTimeoutMilliseconds == nil && blobDirectory == nil
      && setuDirectory == nil
  }

  func seeds() throws -> [PeerAddress] { try seed.map { try PeerAddress($0) } }
}

struct Initialize: AsyncParsableCommand {
  static let configuration = CommandConfiguration(commandName: "init", abstract: "Create a node configuration.")
  @Option(help: "Configuration file.") var config: String?
  @OptionGroup var settings: NodeSettings
  @Option(name: .customLong("node-id"), help: "Existing node UUID to provision. Omit to generate a new identity.")
  var nodeID: String?
  @Option(help: "Cluster name.") var cluster = "indra"
  @Option(name: .customLong("store-id"), help: "UUID shared by all clients and replicas of this store.")
  var storeID: String
  @Option(help: "Original bootstrap node UUID for a client or joining replica.") var bootstrapNode: String?
  @Option(help: "Existing absolute directory for a local store replica.") var replicaDirectory: String?
  @Option(help: "Replica startup mode (bootstrap or join).") var replicaStartup: String?

  func run() async throws {
    guard let storeID = UUID(uuidString: storeID) else { throw ValidationError("Expected a UUID for --store-id") }
    let id =
      try nodeID.map { text in
        guard let id = UUID(uuidString: text) else { throw ValidationError("Expected a UUID for --node-id") }
        return id
      } ?? UUID()
    let hosting: ReplicaHosting
    switch (replicaDirectory, replicaStartup) {
    case (nil, nil):
      hosting = .client(bootstrapNode: try requiredBootstrapNode())
    case (let directory?, "join"):
      hosting = .replica(directory: directory, startup: .join(bootstrapNode: try requiredBootstrapNode()))
    case (let directory?, "bootstrap"):
      guard bootstrapNode == nil else {
        throw ValidationError("--bootstrap-node applies only to clients and joining replicas")
      }
      hosting = .replica(directory: directory, startup: .bootstrap)
    case (_?, _?):
      throw ValidationError("Specify bootstrap or join with --replica-startup")
    default:
      throw ValidationError("Specify both --replica-directory and --replica-startup for a replica")
    }
    let controlSocket = if let socket = settings.socket { socket } else { try await NodePaths.defaultSocket() }
    let configuration = NodeConfiguration(
      id: id, name: settings.name ?? ProcessInfo.processInfo.hostName, cluster: cluster,
      storeID: storeID,
      services: NodeServicesConfiguration(
        replicaHosting: hosting, blobDirectory: settings.blobDirectory, setuDirectory: settings.setuDirectory),
      controlSocket: controlSocket,
      listenHost: settings.listenHost ?? "127.0.0.1", advertisedHost: settings.advertisedHost ?? "127.0.0.1",
      port: settings.port ?? 7331, seeds: try settings.seeds(),
      probeIntervalMilliseconds: settings.probeIntervalMilliseconds ?? 3000,
      requestTimeoutMilliseconds: settings.requestTimeoutMilliseconds ?? 2000)
    let config = try await NodePaths.configuration(override: config)
    try await configuration.create(path: config)
    print("Created \(config)")
  }

  private func requiredBootstrapNode() throws -> UUID {
    guard let bootstrapNode, let id = UUID(uuidString: bootstrapNode) else {
      throw ValidationError("Specify the store's original bootstrap node UUID with --bootstrap-node")
    }
    return id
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
    guard !settings.isEmpty || disableBlob || disableSetu || clearSeeds else {
      throw ValidationError("Specify a setting to change")
    }
    guard settings.blobDirectory == nil || !disableBlob else {
      throw ValidationError("Choose --blob-directory or --disable-blob")
    }
    guard settings.setuDirectory == nil || !disableSetu else {
      throw ValidationError("Choose --setu-directory or --disable-setu")
    }
    guard settings.seed.isEmpty || !clearSeeds else { throw ValidationError("Choose --seed or --clear-seeds") }
    let seeds = try settings.seeds()
    let path = try await NodePaths.configuration(override: config)
    _ = try await NodeConfiguration.update(path: path) {
      [settings, disableBlob, disableSetu, clearSeeds] configuration in
      if let name = settings.name { configuration.name = name }
      if let listenHost = settings.listenHost { configuration.listenHost = listenHost }
      if let advertisedHost = settings.advertisedHost { configuration.advertisedHost = advertisedHost }
      if let port = settings.port { configuration.port = port }
      if let socket = settings.socket { configuration.controlSocket = socket }
      if let interval = settings.probeIntervalMilliseconds { configuration.probeIntervalMilliseconds = interval }
      if let timeout = settings.requestTimeoutMilliseconds { configuration.requestTimeoutMilliseconds = timeout }
      if !seeds.isEmpty || clearSeeds { configuration.seeds = seeds }
      if settings.blobDirectory != nil || disableBlob { configuration.services.blobDirectory = settings.blobDirectory }
      if settings.setuDirectory != nil || disableSetu { configuration.services.setuDirectory = settings.setuDirectory }
    }
    print("Saved \(path). Restart the daemon to apply all settings.")
  }
}

struct Daemon: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Run the node in the foreground for launchd/systemd.")
  @Option(help: "Configuration file.") var config: String?

  func run() async throws {
    let config = try await NodePaths.configuration(override: config)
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
        .status, socket: NodePaths.socket(override: options.socket), timeout: .seconds(65))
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
        .status, socket: NodePaths.socket(override: options.socket), timeout: .seconds(65))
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
    let socket = try await NodePaths.socket(override: options.socket)
    if options.json {
      guard
        case .monitor(let snapshot) = try await NodeControl.request(
          .monitor, socket: socket, timeout: .seconds(65))
      else {
        throw IndraError("Unexpected daemon response")
      }
      try printJSON(snapshot)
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
        .services, socket: NodePaths.socket(override: options.socket), timeout: .seconds(65))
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
      HealthService.key.name, returning: HealthMetrics.self, socket: NodePaths.socket(override: options.socket),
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
        .ping(target), socket: NodePaths.socket(override: options.socket), timeout: .seconds(65)), json: options.json)
  }
}

struct Join: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Save a seed in the config and register with it.")
  @OptionGroup var options: LocalOptions
  @Argument var address: String

  func run() async throws {
    try printPong(
      try await NodeControl.request(
        .join(PeerAddress(address)), socket: NodePaths.socket(override: options.socket), timeout: .seconds(65)),
      json: options.json)
  }
}

struct Reload: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Validate and reload the daemon configuration now.")
  @OptionGroup var options: LocalOptions

  func run() async throws {
    guard
      case .status(let status) = try await NodeControl.request(
        .reload, socket: NodePaths.socket(override: options.socket), timeout: .seconds(65))
    else {
      throw IndraError("Unexpected daemon response")
    }
    try printStatus(status, json: options.json)
  }
}

private func printJSON<Value: Encodable>(_ value: Value) throws {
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
