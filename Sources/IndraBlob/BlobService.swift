import Distributed
package import Foundation
package import IndraRuntime
import NIOCore
import SystemPackage
package import TCPActorSystem
import _NIOFileSystem

package distributed actor BlobService {
  package typealias ActorSystem = TCPActorSystem
  private let directory: FilePath
  private let journal: StagingJournal

  package static func serviceKey(storeID: UUID) -> ServiceKey<BlobService> {
    ServiceKey("indra.blobs.v1." + storeID.uuidString)
  }

  private init(actorSystem: TCPActorSystem, directory: FilePath, journal: StagingJournal) {
    self.actorSystem = actorSystem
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
    try await bind(directory, storeID: context.storeID, nodeID: context.nodeID, journal: journal)
    try await journal.recover()
    let service = BlobService(actorSystem: context.actorSystem, directory: directory, journal: journal)
    try await context.receptionist.register(service, with: serviceKey(storeID: context.storeID))
  }

  // Bind the physical directory before advertising a copy under this node's identity.
  private static func bind(_ directory: FilePath, storeID: UUID, nodeID: UUID, journal: StagingJournal) async throws {
    let name = ".indra-blob-owner"
    let path = directory.appending(name)
    let owner = ByteBuffer(string: "\(storeID.uuidString)\n\(nodeID.uuidString)\n")
    if try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true) == nil {
      let staged = try await StagedFile(path: path, publication: .createOnly, journal: journal)
      do {
        try await staged.write(owner, at: 0)
        try await staged.commit()
        return
      } catch Errno.fileExists {
        await staged.abort()
      } catch {
        await staged.abort()
        throw error
      }
    }
    try await FileSystem.shared.withDirectoryHandle(
      atPath: directory, options: .init(followSymbolicLinks: true, closeOnExec: true)
    ) { dir in
      try await dir.withFileHandle(
        forReadingAt: FilePath(name), options: .init(followSymbolicLinks: false, closeOnExec: true)
      ) { file in
        let info = try await file.info()
        guard info.type == .regular, info.size == owner.readableBytes,
          try await file.readToEnd(fromAbsoluteOffset: 0, maximumSizeAllowed: .bytes(info.size)) == owner
        else { throw IndraError("Blob directory belongs to another store or node") }
      }
      try await dir.synchronize()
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

  package distributed func offerPut(_ ref: BlobRef, from peer: ActorEndpoint) async throws -> TransferTicket {
    let path = directory.appending(ref.sha256)
    let journal = self.journal
    return try await actorSystem.transfers.offer(to: peer, byteCount: ref.byteCount) {
      // Every publisher must match this digest before rename, including concurrent uploads and repairs.
      .sink(try await BlobFileSink(path: path, expected: ref, journal: journal, publication: .replace))
    }
  }

  package distributed func offerGet(_ ref: BlobRef, for peer: ActorEndpoint) async throws -> TransferTicket {
    guard try await exists(ref) else { throw BlobStoreError.unavailable }
    let path = directory.appending(ref.sha256)
    return try await actorSystem.transfers.offer(to: peer, byteCount: ref.byteCount) {
      .source(try await FileSource(path: path, followLinks: false))
    }
  }
}
