public import Foundation
import IndraBlob
import IndraRaft
@_exported public import IndraRuntime

public struct IndraClient: Sendable {
  public var storeID: UUID { store.identity.storeID }
  public var bootstrapNode: UUID { store.identity.bootstrapNode }
  private let store: SocketStore
  private let storage: SocketBlobs

  public var state: any StateClient { store.client }
  public var jobs: any DurableJobs { store.client }
  public var blobs: any BlobStore { storage }
  public var ownedBlobs: any OwnedBlobStore { storage }

  public static func connect(socket: String) async throws -> Self {
    let store = try await SocketStore(socket: socket)
    let storage = SocketBlobs(
      socket: socket, store: store.identity, catalog: store.client, checkActive: store.checkActive)
    return Self(store: store, storage: storage)
  }

  public func shutdown() async { await store.shutdown() }

  public static func withConnection<T: Sendable>(
    socket: String, operation: @Sendable (Self) async throws -> T
  ) async throws -> T {
    let client = try await connect(socket: socket)
    defer { await client.shutdown() }
    return try await operation(client)
  }
}
