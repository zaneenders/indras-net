import IndraBlob
import IndraRaft
@_exported public import IndraRuntime

public func blobStorage(directory: String) -> ServiceInstaller {
  { context in try await BlobService.install(in: context, directory: directory) }
}

extension ServiceContext {
  public var blobs: any BlobStore {
    get async throws { try await BlobClient(context: self) }
  }
}

public func runNode(
  configurationPath: String, socket: String, services: [ServiceInstaller], onReady: @Sendable (NodeIdentity) -> Void
) async throws {
  try await serveNode(
    configurationPath: configurationPath, socket: socket, services: [StoreService.install] + services, onReady: onReady)
}
