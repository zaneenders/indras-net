import Foundation
import IndraBlob
import IndraHealth
import IndraRaft
@_exported public import IndraRuntime
import IndraSetu

extension ServiceContext {
  public var ownedBlobs: any OwnedBlobStore {
    get async throws { try await BlobClient(context: self) }
  }

  public var blobs: any BlobStore {
    get async throws { try await BlobClient(context: self) }
  }
}

public func runNode(
  configuration source: NodeConfigurationFile, services: [ServiceInstaller], onReady: @Sendable (NodeIdentity) -> Void
) async throws {
  var builtIns: [ServiceInstaller] = [StoreService.install, HealthService.install, SocketBlobs.install]
  if let path = source.configuration.services.blobDirectory {
    builtIns.append { context in try await BlobService.install(in: context, directory: path) }
  }
  if let path = source.configuration.services.setuDirectory {
    builtIns.append(SetuService.installer(directory: path))
  }
  try await serveNode(
    configuration: source, services: builtIns + services,
    applicationSocket: ProcessInfo.processInfo.environment["INDRA_APPLICATION_SOCKET"], onReady: onReady)
}
