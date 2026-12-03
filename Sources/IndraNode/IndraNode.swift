import IndraRaft
@_exported public import IndraRuntime

public func runNode(
  configurationPath: String, socket: String, services: [ServiceInstaller], onReady: @Sendable (NodeIdentity) -> Void
) async throws {
  try await serveNode(
    configurationPath: configurationPath, socket: socket, services: [StoreService.install] + services, onReady: onReady)
}
