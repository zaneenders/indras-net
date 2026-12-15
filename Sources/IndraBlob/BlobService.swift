import Distributed
package import Foundation
package import IndraRuntime
import NIOCore
import SetuCore
import SystemPackage
package import TCPActorSystem
import _NIOFileSystem

package distributed actor BlobService {
  package typealias ActorSystem = TCPActorSystem
  private let hostID: UUID
  private let storageID: UUID
  private let storeID: UUID
  private weak var receptionist: Receptionist?
  private let directory: FilePath
  private let journal: StagingJournal

  package static func serviceKey(storeID: UUID) -> ServiceKey<BlobService> {
    ServiceKey("indra.blobs.v2." + storeID.uuidString)
  }

  private init(
    context: ServiceContext, actorSystem: TCPActorSystem, storageID: UUID, directory: FilePath, journal: StagingJournal
  ) {
    self.actorSystem = actorSystem
    self.hostID = context.nodeID
    self.storeID = context.storeID
    self.receptionist = context.receptionist
    self.storageID = storageID
    self.directory = directory
    self.journal = journal
  }

  package static func install(in context: ServiceContext, directory path: String) async throws {
    let directory = FilePath(path)
    guard directory.isAbsolute else { throw IndraError("Specify an absolute blob directory") }
    var ancestor = directory
    var parents: [FilePath] = []
    while try await FileSystem.shared.info(forFileAt: ancestor, infoAboutSymbolicLink: false) == nil {
      ancestor.removeLastComponent()
      parents.append(ancestor)
    }
    try await createPrivateDirectory(at: directory)
    for parent in parents {
      try await FileSystem.shared.withDirectoryHandle(
        atPath: parent, options: .init(followSymbolicLinks: true, closeOnExec: true)
      ) { try await $0.synchronize() }
    }
    let journal = StagingJournal(parent: directory)
    let storageID = try await bind(directory, storeID: context.storeID, nodeID: context.nodeID, journal: journal)
    try await journal.recover()
    let service = BlobService(
      context: context, actorSystem: context.actorSystem, storageID: storageID, directory: directory,
      journal: journal)
    try await context.receptionist.register(service, with: serviceKey(storeID: context.storeID))
  }

  // Bind the physical directory before advertising a copy under this node's identity.
  private static func bind(_ directory: FilePath, storeID: UUID, nodeID: UUID, journal: StagingJournal) async throws
    -> UUID
  {
    let owner = ByteBuffer(string: "\(storeID.uuidString)\n\(nodeID.uuidString)\n")
    guard try await marker(in: directory, name: ".indra-blob-owner", initial: owner, journal: journal) == owner else {
      throw IndraError("Blob directory belongs to another store or node")
    }
    let bytes = try await marker(
      in: directory, name: ".indra-blob-storage-id", initial: ByteBuffer(string: UUID().uuidString), journal: journal)
    guard let id = UUID(uuidString: String(decoding: bytes.readableBytesView, as: UTF8.self)) else {
      throw IndraError("Invalid blob storage identity")
    }
    return id
  }

  private static func marker(in directory: FilePath, name: String, initial: ByteBuffer, journal: StagingJournal)
    async throws -> ByteBuffer
  {
    let path = directory.appending(name)
    if try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true) == nil {
      let staged = try await StagedFile(path: path, publication: .createOnly, journal: journal)
      do {
        try await staged.write(initial, at: 0)
        try await staged.commit()
        return initial
      } catch Errno.fileExists {
        await staged.abort()
      } catch {
        await staged.abort()
        throw error
      }
    }
    return try await FileSystem.shared.withDirectoryHandle(
      atPath: directory, options: .init(followSymbolicLinks: true, closeOnExec: true)
    ) { dir in
      let bytes = try await dir.withFileHandle(
        forReadingAt: FilePath(name), options: .init(followSymbolicLinks: false, closeOnExec: true)
      ) { file in
        let info = try await file.info()
        guard info.type == .regular, info.size == initial.readableBytes else {
          throw IndraError("Invalid blob directory marker \(name)")
        }
        return try await file.readToEnd(fromAbsoluteOffset: 0, maximumSizeAllowed: .bytes(info.size))
      }
      try await dir.synchronize()
      return bytes
    }
  }

  private func exists(_ ref: BlobRef) async throws -> Bool {
    let path = directory.appending(ref.sha256)
    guard let info = try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true) else {
      return false
    }
    guard info.type == .regular, info.size == ref.byteCount else { throw BlobStoreError.integrityMismatch }
    return true
  }

  package distributed func has(_ ref: BlobRef) async throws -> Bool {
    guard try await exists(ref) else { return false }
    try await verifyPublishedBlob(at: directory.appending(ref.sha256), expected: ref)
    return true
  }

  // Only resolve peers advertising blob storage in this store. The initiator
  // supplies a node ID, never an arbitrary network address or filesystem path.
  distributed func replicate(_ ref: BlobRef, from node: UUID) async throws -> UUID {
    guard node != hostID, let receptionist,
      let host = await receptionist.services(for: Self.serviceKey(storeID: storeID)).first(where: { $0.node.id == node }
      )
    else { throw BlobStoreError.unavailable }
    let source = try BlobService.resolve(id: host.registration.address, using: actorSystem)
    let ticket = try await source.offerGet(ref, for: actorSystem.endpoint)
    guard ticket.endpoint == source.id.endpoint, ticket.byteCount == ref.byteCount, ticket.kind == .blob else {
      throw RPCError.invalidMessage
    }
    let path = directory.appending(ref.sha256)
    let journal = self.journal
    try await actorSystem.transfers.startPull(ticket) {
      try await BlobFileSink(path: path, expected: ref, journal: journal, publication: .replace)
    }
    return ticket.id
  }

  distributed func pollReplica(_ id: UUID) async throws -> PullStatus {
    try await actorSystem.transfers.pollPull(id)
  }

  distributed func cancelReplica(_ id: UUID) async {
    await actorSystem.transfers.cancelPull(id)
  }

  package distributed func offerPut(_ ref: BlobRef, from peer: ActorEndpoint) async throws -> TransferTicket {
    let path = directory.appending(ref.sha256)
    let journal = self.journal
    return try await actorSystem.transfers.offer(to: peer, byteCount: ref.byteCount, kind: .blob) {
      // Every publisher must match this digest before rename, including concurrent uploads and repairs.
      .sink(try await BlobFileSink(path: path, expected: ref, journal: journal, publication: .replace))
    }
  }

  package distributed func offerGet(_ ref: BlobRef, for peer: ActorEndpoint) async throws -> TransferTicket {
    guard try await exists(ref) else { throw BlobStoreError.unavailable }
    let path = directory.appending(ref.sha256)
    return try await actorSystem.transfers.offer(to: peer, byteCount: ref.byteCount, kind: .blob) {
      .source(try await FileSource(path: path, followLinks: false))
    }
  }
}

extension BlobService {
  package distributed func ownedStorageID() -> UUID { storageID }

  private func ownedPath(_ ref: OwnedBlobRef) throws -> FilePath {
    guard ref.host == hostID else { throw BlobStoreError.invalidReference }
    guard ref.storageID == storageID else { throw BlobStoreError.unavailable }
    return directory.appending("owned-\(ref.allocation.uuidString)-\(ref.content.sha256)-\(ref.content.byteCount)")
  }

  // Create-only publication cannot overwrite a release marker, even if the upload ticket is already in flight.
  // The marker length is distinct from the promised payload length, including for an empty payload.
  private func ownedExists(_ ref: OwnedBlobRef, at path: FilePath) async throws -> Bool {
    guard let info = try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true) else {
      return false
    }
    guard info.type == .regular else { throw BlobStoreError.integrityMismatch }
    if info.size == (ref.content.byteCount == 0 ? 1 : 0) { throw BlobStoreError.released }
    guard info.size == ref.content.byteCount else { throw BlobStoreError.integrityMismatch }
    return true
  }

  package distributed func hasOwned(_ ref: OwnedBlobRef) async throws -> Bool {
    let path = try ownedPath(ref)
    guard try await ownedExists(ref, at: path) else { return false }
    try await verifyPublishedBlob(at: path, expected: ref.content)
    return true
  }

  package distributed func offerOwnedGet(_ ref: OwnedBlobRef, for peer: ActorEndpoint) async throws -> TransferTicket {
    let path = try ownedPath(ref)
    guard try await ownedExists(ref, at: path) else { throw BlobStoreError.unavailable }
    return try await actorSystem.transfers.offer(to: peer, byteCount: ref.content.byteCount, kind: .ownedBlob) {
      .source(try await FileSource(path: path, followLinks: false))
    }
  }

  package distributed func offerOwnedPut(_ ref: OwnedBlobRef, from peer: ActorEndpoint) async throws -> TransferTicket {
    let path = try ownedPath(ref)
    let journal = self.journal
    return try await actorSystem.transfers.offer(to: peer, byteCount: ref.content.byteCount, kind: .ownedBlob) {
      .sink(try await BlobFileSink(path: path, expected: ref.content, journal: journal, publication: .createOnly))
    }
  }

  package distributed func releaseOwned(_ ref: OwnedBlobRef) async throws {
    let path = try ownedPath(ref)
    let marker = try await StagedFile(path: path, publication: .replace, journal: journal)
    do {
      if ref.content.byteCount == 0 { try await marker.write(ByteBuffer(bytes: [0]), at: 0) }
      try await marker.commit()
    } catch {
      await marker.abort()
      throw error
    }
  }
}
