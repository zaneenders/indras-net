import Distributed
package import Foundation
package import IndraRuntime
import NIOCore
import RaftCore
import TCPActorSystem
import _NIOFileSystem

package struct RaftStoreIdentity: Codable, Hashable, Sendable {
  static let commandName = "indra.raft.configured-store.v1"

  enum Query: String, Codable, Sendable { case configured }

  package let storeID: String
  package let bootstrapNode: String

  package init(storeID: String, bootstrapNode: String) {
    self.storeID = storeID
    self.bootstrapNode = bootstrapNode
  }
}

struct RaftIdentity: Codable, Equatable, Sendable {
  let cluster: String
  let storeID: String
  let bootstrapNode: PeerId

  var store: RaftStoreIdentity { .init(storeID: storeID, bootstrapNode: bootstrapNode) }
}

struct RaftForward: Codable, Sendable {
  static let commandName = "indra.raft.forward.v2"
  let peer: String?
  let group: RaftStoreIdentity?
  let request: RaftRequest
}

package struct RaftWorkerOnly: Codable, Sendable {
  static let commandName = "indra.raft.worker-only.v1"
  enum Reply: String, Codable, Sendable { case restartRequired }

  let group: RaftStoreIdentity
  let node: UUID
  let requestID: UUID

  package init(group: RaftStoreIdentity, node: UUID, requestID: UUID) {
    self.group = group
    self.node = node
    self.requestID = requestID
  }
}

package enum StoreService: Sendable {
  package static let maximumWorkerSlots = 128
  package static let install: ServiceInstaller = RaftService.installer(hooks: nil)

  package static func isWorkerService(_ key: String) -> Bool {
    key == JobWorkerService.serviceName || key.hasPrefix(JobWorkerService.serviceName + ".")
  }
}

distributed actor RaftService {
  typealias ActorSystem = TCPActorSystem
  typealias SnapshotReplyHook = @Sendable (InstallSnapshot.Args, InstallSnapshot.Reply) async -> Void
  struct TransferHooks: Sendable {
    let beforeSnapshotReply: SnapshotReplyHook?
    let beforeBodyReceive: (@Sendable () async -> Void)?
  }
  static let key = ServiceKey<RaftService>(RaftStatus.serviceName)

  private let host: RaftHost
  private let transport: RaftTransport
  private let hooks: TransferHooks?

  private init(
    actorSystem: TCPActorSystem, host: RaftHost, transport: RaftTransport, hooks: TransferHooks?
  ) {
    self.actorSystem = actorSystem
    self.host = host
    self.transport = transport
    self.hooks = hooks
  }

  static func installer(hooks: TransferHooks?) -> ServiceInstaller {
    { context in
      let transport = RaftTransport(
        receptionist: context.receptionist, system: context.actorSystem, cluster: context.cluster,
        storeID: context.storeID.uuidString)
      if case .client(let bootstrapNode) = context.replicaHosting {
        let identity = RaftIdentity(
          cluster: context.cluster, storeID: context.storeID.uuidString, bootstrapNode: bootstrapNode.uuidString)
        try transport.pin(identity)
      }
      let client = try await StoreClient.install(in: context, transport: transport)
      try await context.receptionist.registerQuery(for: key, timeout: .milliseconds(800)) { service, cluster in
        try await service.status(cluster: cluster)
      }
      try await context.receptionist.registerCommand(RaftForward.commandName) { (command: RaftForward) in
        try await transport.forward(command, until: nil)
      }
      try await context.receptionist.registerCommand(RaftStoreIdentity.commandName) { (_: RaftStoreIdentity.Query) in
        guard let store = transport.configuredStore else { throw RaftServiceError.awaitingBootstrap }
        return store
      }
      try await context.receptionist.registerCommand(RaftInspection.commandName, run: transport.inspect)
      let node = context.nodeID.uuidString
      guard case .replica(let directory, let startup) = context.replicaHosting else {
        try await context.receptionist.registerCommand(key.name) { (request: RaftRequest) -> RaftReply in
          if case .status = request { return .client(node) }
          return try await transport.forward(RaftForward(peer: nil, group: nil, request: request), until: nil)
        }
        return
      }
      let mode: RaftStartMode =
        switch startup {
        case .bootstrap: .bootstrap
        case .join(let bootstrapNode): .join(bootstrapNode.uuidString)
        }
      try await activate(
        directory: FilePath(directory), mode: mode, context: context, transport: transport,
        hooks: hooks)
      try await context.receptionist.registerCommand(RaftWorkerOnly.commandName) { (command: RaftWorkerOnly) in
        try await configureWorkerOnly(command, context: context, client: client, transport: transport)
      }
    }
  }

  private static func configureWorkerOnly(
    _ command: RaftWorkerOnly, context: ServiceContext, client: StoreClient, transport: RaftTransport
  ) async throws -> RaftWorkerOnly.Reply {
    guard command.node == context.nodeID, command.group == transport.configuredStore,
      let bootstrapNode = UUID(uuidString: command.group.bootstrapNode)
    else { throw RaftServiceError.wrongReplica }
    guard await client.hasJobHandlers else { throw IndraError("This daemon has no registered job handlers") }
    guard
      case .status(let status) = try await transport.forward(
        RaftForward(peer: nil, group: command.group, request: .status), until: nil),
      let configuration = status.configuration
    else { throw RaftServiceError.invalidState }
    guard configuration.previousVoters == nil else { throw StoreMembershipError.changeInProgress }
    let id = command.node.uuidString
    if configuration.voters.contains(id) || configuration.readers.contains(id) {
      let request = RaftRequest.changeMembership(.drop([command.node]), requestID: command.requestID)
      let reply = try await transport.forward(
        RaftForward(peer: nil, group: command.group, request: request), until: nil)
      _ = try reply.writeResult(for: command.requestID)
    }
    try await context.stageReplicaClient(bootstrapNode: bootstrapNode)
    return .restartRequired
  }

  private static func activate(
    directory: FilePath, mode: RaftStartMode, context: ServiceContext, transport: RaftTransport,
    hooks: TransferHooks?
  ) async throws {
    let node = context.nodeID.uuidString
    let host = try await RaftHost.open(
      in: directory, node: node, cluster: context.cluster, storeID: context.storeID.uuidString,
      mode: mode, beforeSnapshotCommit: nil)
    let service = RaftService(
      actorSystem: context.actorSystem, host: host, transport: transport, hooks: hooks)
    do {
      try transport.pin(host.identity)
      try await context.onShutdown { await host.stop() }
      try await context.receptionist.register(service, with: key)
      try await context.receptionist.registerCommand(key.name) { (request: RaftRequest) -> RaftReply in
        if case .status = request { return try await host.execute(request) }
        return try await transport.forward(RaftForward(peer: node, group: nil, request: request), until: nil)
      }
      await host.start(transport: transport)
    } catch {
      await host.stop()
      throw error
    }
  }

  distributed func execute(_ payload: ByteBuffer, identity: RaftIdentity) async throws -> RaftReply {
    try validateIdentity(identity)
    let request = try JSONDecoder().decode(RaftRequest.self, from: Data(payload.readableBytesView))
    do {
      return try await host.execute(request)
    } catch RaftServiceError.stopped {
      return .notLeader(nil)
    }
  }

  distributed func status(cluster: String) async throws -> RaftStatus {
    try validateCluster(cluster)
    guard case .status(let status) = try await host.execute(.status) else { throw RaftServiceError.invalidState }
    return status
  }

  distributed func inspect(
    _ query: RaftInspection.Query, identity: RaftIdentity
  ) async throws -> RaftInspectionReply {
    try validateIdentity(identity)
    switch query {
    case .log(let before):
      return .log(try await host.inspectLog(before: before))
    case .snapshot(let cursor):
      return .snapshot(try await host.inspectSnapshot(cursor: cursor))
    case .diagnostics(let before):
      return .diagnostics(try await host.inspectDiagnostics(before: before))
    }
  }

  distributed func vote(_ request: RequestVote.Args, identity: RaftIdentity) async throws -> RequestVote.Reply {
    try validateIdentity(identity)
    return try await host.vote(request)
  }

  distributed func append(
    _ request: RaftAppendRequest, bodies: RaftBodyTransfer?, identity: RaftIdentity
  ) async throws -> RaftAppendResponse {
    try validateIdentity(identity)
    var received: [Data] = []
    if let bodies {
      received = try await RaftTransport.timed(until: .now + RaftBodyTransfer.timeout) { [actorSystem, hooks] in
        try await bodies.receive(using: actorSystem.transfers, beforeReceive: hooks?.beforeBodyReceive)
      }
    }
    do {
      return .appended(try await host.append(request.arguments, bodies: received))
    } catch let missing as MissingValueBodies {
      return .missing(missing.references)
    }
  }

  distributed func install(
    _ request: InstallSnapshot.Args, identity: RaftIdentity
  ) async throws -> InstallSnapshot.Reply {
    try validateIdentity(identity)
    let reply = try await host.install(request, now: { .now })
    await hooks?.beforeSnapshotReply?(request, reply)
    return reply
  }

  private func validateCluster(_ cluster: String) throws {
    guard cluster == transport.cluster else { throw IndraError("Peer uses a different cluster") }
  }

  private func validateIdentity(_ identity: RaftIdentity) throws {
    guard identity == host.identity else { throw RaftServiceError.wrongReplica }
  }
}
