package import TCPActorSystem

package import struct Foundation.UUID

public typealias ServiceInstaller = @Sendable (ServiceContext) async throws -> Void
package protocol NodeStoreClient: StateClient, DurableJobs, BlobCatalog {}

public struct ServiceContext: Sendable {
  package let actorSystem: TCPActorSystem
  package let receptionist: Receptionist
  package let cluster: String
  package let storeID: UUID
  package let replicaHosting: ReplicaHosting
  package let configurationPath: String
  package let started: ContinuousClock.Instant
  package let nodeID: UUID
  let runtime: NodeRuntime

  public var jobs: any DurableJobs {
    get async throws { try await runtime.storeClient() }
  }

  public var state: any StateClient {
    get async throws { try await runtime.storeClient() }
  }

  package var blobCatalog: any BlobCatalog {
    get async throws { try await runtime.storeClient() }
  }

  package func installStoreClient(_ client: any NodeStoreClient) async throws {
    try await runtime.installStoreClient(client)
  }

  package func stageReplicaClient(bootstrapNode: UUID) async throws {
    try await runtime.stageReplicaClient(bootstrapNode: bootstrapNode)
  }

  package func onShutdown(_ action: @escaping @Sendable () async -> Void) async throws {
    try await runtime.addServiceShutdown(action)
  }
}

package struct LocalStoreIdentity: Codable, Equatable, Sendable {
  package let nodeID: UUID
  package let storeID: UUID
  package let bootstrapNode: UUID

  package init(context: ServiceContext) {
    nodeID = context.nodeID
    storeID = context.storeID
    switch context.replicaHosting {
    case .client(let id), .replica(_, .join(let id)): bootstrapNode = id
    case .replica(_, .bootstrap): bootstrapNode = nodeID
    }
  }
}
