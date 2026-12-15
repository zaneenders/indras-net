import Foundation
import IndraRuntime
import NIOCore
import RaftCore
import SetuCore
import Synchronization
import TCPActorSystem
import _NIOFileSystem

final class RaftTransport: Sendable {
  static let snapshotChunkBytes = ReplicationLimits.maximumPayloadBytes

  // The first, small offer also probes the follower's staged offset on a retry.
  static func windowSize(offset: UInt64, total: UInt64) throws -> Int64 {
    guard offset < total, total <= UInt64(Int64.max) else { throw RPCError.invalidMessage }
    let limit = offset == 0 ? 16 * 1_024 : snapshotChunkBytes
    return min(Int64(limit), Int64(total - offset))
  }

  func validateSource(_ ticket: TransferTicket, leader: PeerId) async throws {
    guard try await target(leader).service.id.endpoint == ticket.endpoint else { throw RPCError.invalidMessage }
  }

  private struct Route: Sendable {
    weak var receptionist: Receptionist?
    var identity: RaftIdentity?
    var leader: ActorAddress?
  }

  private let route: Mutex<Route>
  private let system: TCPActorSystem
  let cluster: String
  let storeID: String

  private struct Target: Sendable {
    let node: NodeIdentity
    let service: RaftService
  }

  private struct Report: Sendable {
    let target: Target
    let status: RaftStatus
  }

  init(receptionist: Receptionist, system: TCPActorSystem, cluster: String, storeID: String) {
    self.route = Mutex(Route(receptionist: receptionist, identity: nil, leader: nil))
    self.system = system
    self.cluster = cluster
    self.storeID = storeID
  }

  var configuredStore: RaftStoreIdentity? { route.withLock { $0.identity?.store } }

  func pin(_ identity: RaftIdentity) throws {
    guard identity.cluster == cluster, identity.storeID == storeID else { throw RaftServiceError.wrongReplica }
    try route.withLock { route in
      guard route.identity == nil || route.identity == identity else { throw RaftServiceError.wrongReplica }
      route.identity = identity
    }
  }

  private func status(of target: Target, until limit: ContinuousClock.Instant?) async throws -> RaftStatus {
    let timeout = ContinuousClock.now + .milliseconds(600)
    let status = try await Self.timed(until: min(timeout, limit ?? timeout)) {
      try await target.service.status(cluster: self.cluster)
    }
    guard status.node == target.node.id.uuidString else { throw RaftServiceError.wrongReplica }
    return status
  }

  func inspect(_ request: RaftInspection) async throws -> RaftInspectionReply {
    let target = try await target(request.peer)
    let status = try await status(of: target, until: nil)
    guard status.store == request.group else { throw RaftServiceError.wrongReplica }
    let identity = RaftIdentity(
      cluster: cluster, storeID: request.group.storeID, bootstrapNode: request.group.bootstrapNode)
    return try await Self.timed(until: .now + .seconds(5)) {
      try await target.service.inspect(request.query, identity: identity)
    }
  }

  func forward(_ command: RaftForward, until callerDeadline: ContinuousClock.Instant?) async throws -> RaftReply {
    try Task.checkCancellation()
    let started = ContinuousClock.now
    let membershipDeadline = started + .seconds(62)
    let limit = callerDeadline ?? membershipDeadline
    var deadline = min(started + .seconds(6), limit)
    guard started < deadline else { throw RaftServiceError.noLeader }
    guard let identity = route.withLock({ $0.identity }) else { throw RaftServiceError.awaitingBootstrap }
    guard command.group == nil || command.group == identity.store else { throw RaftServiceError.wrongReplica }
    let payload = ByteBuffer(bytes: try JSONEncoder().encode(command.request))
    var waitingForMembership = false
    var hint: PeerId?
    if let peer = command.peer {
      let preferred = try await target(peer)
      hint = preferred.node.id.uuidString
      let status: RaftStatus
      do {
        status = try await self.status(of: preferred, until: deadline)
      } catch RPCError.timedOut where .now >= deadline {
        throw RaftServiceError.noLeader
      }
      guard status.group == storeID else { throw IndraError("Peer uses a different store ID") }
      guard status.bootstrapNode == identity.bootstrapNode else { throw RaftServiceError.wrongReplica }
      if case .status = command.request { return .status(status) }
    }

    while ContinuousClock.now < deadline {
      let replicas = await replicaServices()
      let cached: ActorAddress? =
        switch command.request {
        case .status: nil
        default: route.withLock { $0.leader }
        }
      var candidate: Target?
      if let cached, let replica = replicas.first(where: { $0.registration.address == cached }) {
        candidate = resolve(replica)
      }
      if candidate == nil {
        let report = try await discoverLeader(
          among: replicas.compactMap(resolve), for: identity, hint: hint, until: deadline)
        if case .status = command.request, let report { return .status(report.status) }
        candidate = report?.target
      }
      if let candidate {
        let address = candidate.service.id
        let reply: RaftReply
        do {
          reply = try await Self.timed(until: min(.now + .seconds(3), deadline)) {
            try await candidate.service.execute(payload, identity: identity)
          }
        } catch let error as RPCError
          where [.unknownActor, .timedOut, .disconnected, .shutDown, .overloaded].contains(error)
        {
          reply = .notLeader(nil)
        } catch RaftServiceError.wrongReplica where address == cached {
          reply = .notLeader(nil)
        }
        if case .notLeader(let leader) = reply {
          hint = leader
          route.withLock { route in
            if route.leader == address { route.leader = nil }
          }
        } else {
          route.withLock { route in
            if route.leader == cached { route.leader = address }
          }
          guard case .membershipPending = reply else { return reply }
          waitingForMembership = true
          deadline = min(membershipDeadline, limit)
        }
      }
      try await Task.sleep(until: min(.now + .milliseconds(75), deadline))
    }
    if waitingForMembership { throw StoreMembershipError.pending }
    throw RaftServiceError.noLeader
  }

  func vote(peer: PeerId, identity: RaftIdentity, request: RequestVote.Args) async throws -> RequestVote.Reply {
    let target = try await target(peer)
    return try await Self.timed(until: .now + .milliseconds(650)) {
      try await target.service.vote(request, identity: identity)
    }
  }

  func append(peer: PeerId, identity: RaftIdentity, transfer: BodyReplication, storage: RaftStorage) async throws
    -> AppendEntries.Reply
  {
    let target = try await target(peer)
    let response = try await Self.timed(until: .now + .milliseconds(650)) {
      try await target.service.append(transfer.request, bodies: nil, identity: identity)
    }
    switch response {
    case .appended(let reply): return reply
    case .missing(let references):
      guard !references.isEmpty, references.isSubset(of: transfer.references) else { throw RPCError.invalidMessage }
      let bodies = try await storage.bodies(for: references)
      let offer = try await RaftBodyTransfer.offer(bodies, to: target.service.id.endpoint, using: system.transfers)
      defer { await system.transfers.withdraw(offer.ticket.id) }
      let retry = try await Self.timed(until: .now + RaftBodyTransfer.timeout) {
        try await target.service.append(transfer.request, bodies: offer, identity: identity)
      }
      guard case .appended(let reply) = retry else { throw RPCError.invalidMessage }
      return reply
    }
  }

  func install(
    peer: PeerId, identity: RaftIdentity, image: ReadFileHandle, request: InstallSnapshot.Args
  ) async throws -> InstallSnapshot.Reply {
    guard request.totalLength <= UInt64(Int64.max) else { throw RPCError.invalidMessage }
    let target = try await target(peer)
    var offset: UInt64 = 0
    while offset < request.totalLength {
      try Task.checkCancellation()
      let size = try Self.windowSize(offset: offset, total: request.totalLength)
      let chunk = try await image.readChunk(fromAbsoluteOffset: Int64(offset), length: .bytes(size))
      guard chunk.readableBytes == size else { throw RPCError.invalidMessage }
      let source = BufferSource(bytes: chunk)
      let ticket = try await system.transfers.offer(
        to: target.service.id.endpoint, byteCount: size, kind: .raftSnapshot
      ) { .source(source) }
      defer { await system.transfers.withdraw(ticket.id) }
      let args = InstallSnapshot.Args(
        term: request.term, rpcId: request.rpcId, leaderId: request.leaderId,
        lastIncludedIndex: request.lastIncludedIndex, lastIncludedTerm: request.lastIncludedTerm,
        offset: offset, totalLength: request.totalLength, checksum: request.checksum,
        data: Data())
      let reply = try await Self.timed(until: .now + .seconds(10)) {
        try await target.service.install(args, ticket: ticket, identity: identity)
      }
      guard reply.rpcId == args.rpcId, reply.lastIncludedIndex == args.lastIncludedIndex else {
        throw RPCError.invalidMessage
      }
      if reply.term > args.term { return reply }
      guard reply.term == args.term else { throw RPCError.invalidMessage }
      if reply.installed {
        guard reply.nextOffset == request.totalLength else { throw RPCError.invalidMessage }
        return reply
      }
      let end = offset + UInt64(size)
      guard reply.nextOffset == end || (offset == 0 && reply.nextOffset > end),
        reply.nextOffset < request.totalLength
      else {
        throw RPCError.invalidMessage
      }
      if reply.nextOffset > end { system.transfers.monitor.recordRetry() }
      offset = reply.nextOffset
    }
    throw RPCError.invalidMessage
  }

  private func replicaServices() async -> [DiscoveredService] {
    guard let receptionist = route.withLock({ $0.receptionist }) else { return [] }
    return await receptionist.services(for: RaftService.key)
  }

  private func resolve(_ replica: DiscoveredService) -> Target? {
    guard let service = try? RaftService.resolve(id: replica.registration.address, using: system) else { return nil }
    return Target(node: replica.node, service: service)
  }

  private func target(_ peer: String) async throws -> Target {
    let id = UUID(uuidString: peer)
    let replicas = await replicaServices()
    let matches = replicas.lazy.filter { replica in
      if let id { return replica.node.id == id }
      return replica.node.name == peer
    }.compactMap(resolve)
    var iterator = matches.makeIterator()
    guard let match = iterator.next() else { throw RPCError.unknownActor }
    guard iterator.next() == nil else { throw IndraError("Ambiguous Raft peer. Specify the node UUID.") }
    return match
  }

  private func storeReports(among targets: [Target], until deadline: ContinuousClock.Instant) async -> [Report] {
    return await withTaskGroup(of: Report?.self) { tasks in
      for target in targets {
        tasks.addTask {
          guard let status = try? await self.status(of: target, until: deadline), status.group == self.storeID else {
            return nil
          }
          return Report(target: target, status: status)
        }
      }
      var reports: [Report] = []
      for await result in tasks {
        if let result { reports.append(result) }
      }
      return reports
    }
  }

  private func discoverLeader(
    among targets: [Target], for identity: RaftIdentity, hint: PeerId?, until deadline: ContinuousClock.Instant
  ) async throws -> Report? {
    let available = await storeReports(among: targets, until: deadline)
    try Task.checkCancellation()
    guard ContinuousClock.now < deadline else { return nil }
    let matching = available.filter { $0.status.bootstrapNode == identity.bootstrapNode }
    guard available.isEmpty || !matching.isEmpty else { throw RaftServiceError.wrongReplica }
    return matching.max { left, right in
      if (left.status.role == "leader") != (right.status.role == "leader") { return right.status.role == "leader" }
      if left.status.term != right.status.term { return left.status.term < right.status.term }
      return left.status.node != hint && right.status.node == hint
    }
  }

  static func timed<Value: Sendable>(
    until deadline: ContinuousClock.Instant, run: @escaping @Sendable () async throws -> Value
  ) async throws -> Value {
    try await withThrowingTaskGroup(of: Value.self) { tasks in
      tasks.addTask {
        try Task.checkCancellation()
        guard ContinuousClock.now < deadline else { throw RPCError.timedOut }
        return try await run()
      }
      tasks.addTask {
        try await Task.sleep(until: deadline)
        throw RPCError.timedOut
      }
      defer { tasks.cancelAll() }
      guard let result = try await tasks.next(), ContinuousClock.now < deadline else { throw RPCError.timedOut }
      return result
    }
  }
}
