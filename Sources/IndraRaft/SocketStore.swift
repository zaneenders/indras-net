import Foundation
package import IndraRuntime
import TCPActorSystem

private enum LocalStoreReply: Codable, Sendable {
  case success(RaftReply)
  case readError(StateReadError)
  case raftError(RaftServiceError)
}

private struct LocalStoreRequest: Codable, Sendable {
  let identity: LocalStoreIdentity
  let request: RaftRequest
}

private struct WorkerRegistration: Codable, Sendable {
  let identity: LocalStoreIdentity
  let capability: JobCapability
  let maxConcurrent: Int
}

extension WorkerDefinition {
  func publish(system: TCPActorSystem, receptionist: Receptionist) async throws -> @Sendable () async -> Void {
    let service = JobWorkerService(actorSystem: system, definition: self)
    let name = "\(JobWorkerService.serviceName).\(capability.queue).\(capability.name).v\(capability.version)"
    let key = ServiceKey<JobWorkerService>(name.utf8.count <= 128 ? name : JobWorkerService.serviceName)
    try await receptionist.register(service, with: key)
    return { await receptionist.unregister(service, from: key) }
  }
}

struct SocketRoute: Sendable {
  private static let command = ApplicationService.store
  private static let worker = ApplicationService.worker
  private static let handshake = ApplicationService.connect
  private struct Hello: Codable, Sendable {}

  let socket: String
  let identity: LocalStoreIdentity

  static func connect(socket: String) async throws -> Self {
    let identity = try await NodeControl.command(
      handshake, input: Hello(), returning: LocalStoreIdentity.self, socket: socket, timeout: .seconds(2))
    return Self(socket: socket, identity: identity)
  }

  static func install(in context: ServiceContext, transport: RaftTransport) async throws {
    let identity = LocalStoreIdentity(context: context)
    let group = RaftStoreIdentity(
      storeID: identity.storeID.uuidString, bootstrapNode: identity.bootstrapNode.uuidString)
    try await context.receptionist.registerCommand(handshake) { (_: Hello) in
      guard transport.configuredStore == group else { throw RaftServiceError.wrongReplica }
      return identity
    }
    try await context.receptionist.registerCommand(command) { (input: LocalStoreRequest) -> LocalStoreReply in
      guard input.identity == identity else { throw RaftServiceError.wrongReplica }
      switch input.request {
      case .commitBatch, .recordBlob, .blobReplicas, .blobInventory, .jobMutation, .jobSummary,
        .prepareClaim, .jobTime, .get, .values, .scan:
        break
      default: throw RaftServiceError.invalidState
      }
      do {
        let forward = RaftForward(peer: nil, group: group, request: input.request)
        return .success(try await transport.forward(forward, until: nil))
      } catch let error as StateReadError {
        return .readError(error)
      } catch let error as RaftServiceError {
        return .raftError(error)
      }
    }
    let receptionist = context.receptionist
    let system = context.actorSystem
    try await receptionist.registerSession(worker) { (request: WorkerRegistration, session) in
      guard request.identity == identity, group == transport.configuredStore,
        (1...StoreService.maximumWorkerSlots).contains(request.maxConcurrent),
        (1...128).contains(request.capability.name.utf8.count),
        (1...128).contains(request.capability.queue.utf8.count)
      else { throw RaftServiceError.invalidState }
      let definition = WorkerDefinition(
        storeID: transport.storeID, capability: request.capability, maxConcurrent: request.maxConcurrent)
      let withdraw = try await definition.publish(system: system, receptionist: receptionist)
      defer { await withdraw() }
      repeat {
        try await session.send(true)
      } while try await session.receive(Bool.self)
    }
  }

  func request(_ request: RaftRequest, until deadline: ContinuousClock.Instant?) async throws -> RaftReply {
    let timeout = deadline.map { ContinuousClock.now.duration(to: $0) } ?? NodeControl.commandTimeout
    guard timeout > .zero else { throw RaftServiceError.noLeader }
    let reply = try await NodeControl.command(
      Self.command, input: LocalStoreRequest(identity: identity, request: request),
      returning: LocalStoreReply.self, socket: socket, timeout: timeout)
    switch reply {
    case .success(let reply): return reply
    case .raftError(let error): throw error
    case .readError(let error): throw error
    }
  }

  // Keep the advertisement scoped to the worker process. Reattach after a daemon restart.
  func advertise(_ capability: JobCapability, maxConcurrent: Int) async throws -> Task<Void, Never> {
    let registration = WorkerRegistration(identity: identity, capability: capability, maxConcurrent: maxConcurrent)
    let (ready, signal) = AsyncThrowingStream<Void, any Error>.makeStream(bufferingPolicy: .bufferingOldest(1))
    let task = Task {
      while !Task.isCancelled {
        do {
          try await LocalSession.open(socket: socket, service: Self.worker, request: registration) { session in
            guard try await session.receive(Bool.self) else { throw RaftServiceError.invalidState }
            signal.yield(())
            signal.finish()
            while !Task.isCancelled {
              try await Task.sleep(for: .seconds(5))
              try await session.send(true)
              guard try await session.receive(Bool.self) else { throw RaftServiceError.stopped }
            }
          }
        } catch {
          // Finishing an already delivered startup signal has no effect.
          signal.finish(throwing: error)
          do { try await Task.sleep(for: .seconds(1)) } catch { return }
        }
      }
    }
    do {
      var iterator = ready.makeAsyncIterator()
      guard try await iterator.next() != nil else { throw CancellationError() }
      return task
    } catch {
      task.cancel()
      await task.value
      throw error
    }
  }
}

package struct SocketStore: Sendable {
  private let store: StoreClient
  package var client: any NodeStoreClient { store }

  package let identity: LocalStoreIdentity

  package init(socket: String) async throws {
    let route = try await SocketRoute.connect(socket: socket)
    identity = route.identity
    store = StoreClient(route: route)
  }

  package func checkActive() async throws { try await store.checkActive() }

  package func shutdown() async { await store.stop() }
}
