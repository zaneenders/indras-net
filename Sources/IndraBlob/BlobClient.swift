import Crypto
import Distributed
import Foundation
package import IndraRuntime
import SystemPackage
import TCPActorSystem
import _NIOFileSystem

package struct BlobClient: BlobStore {
  private let receptionist: Receptionist
  private let system: TCPActorSystem
  private let key: ServiceKey<BlobService>
  private let journal: StagingJournal

  package init(context: ServiceContext) async throws {
    receptionist = context.receptionist
    system = context.actorSystem
    key = BlobService.serviceKey(storeID: context.storeID)
    let config = try await absolutePath(FilePath(context.configurationPath))
    journal = StagingJournal(parent: config.removingLastComponent())
  }

  private func hosts(for blob: BlobRef) async -> [DiscoveredService] {
    let hosts = await receptionist.services().filter {
      $0.registration.key == key.name && $0.registration.actorType == String(reflecting: BlobService.self)
    }
    // Rendezvous hashing spreads objects across nodes and preserves the ranking of surviving hosts.
    return hosts.map { host in
      let score = SHA256.hash(data: Data((blob.sha256 + host.node.id.uuidString).utf8))
      return (host: host, score: score)
    }.sorted { $1.score.lexicographicallyPrecedes($0.score) }.map(\.host)
  }

  package func put(fileAt path: String, copies: Int) async throws -> BlobRef {
    guard copies > 0 else { throw BlobStoreError.invalidCopyCount }
    try Task.checkCancellation()
    let path = FilePath(path)
    let blob: BlobRef
    do {
      let source = try await FileSource(path: path, followLinks: true)
      defer { await source.close() }
      blob = try await source.reference()
    }
    let hosts = await hosts(for: blob)
    guard Set(hosts.map(\.node.id)).count >= copies else { throw BlobStoreError.insufficientCopies }
    var confirmed: Set<UUID> = []
    for host in hosts where !confirmed.contains(host.node.id) {
      try Task.checkCancellation()
      do {
        let service = try BlobService.resolve(id: host.registration.address, using: system)
        try await store(blob, from: path, on: service)
        confirmed.insert(host.node.id)
        if confirmed.count == copies { return blob }
      } catch {
        try Task.checkCancellation()
      }
    }
    throw BlobStoreError.insufficientCopies
  }

  private func store(_ blob: BlobRef, from path: FilePath, on service: BlobService) async throws {
    do {
      if try await service.has(blob) { return }
    } catch BlobStoreError.integrityMismatch {
      // Re-uploading a verified source repairs a damaged copy.
    } catch RPCError.timedOut {
      // A large existing copy can take longer to hash than a control RPC allows.
      try Task.checkCancellation()
    }
    let ticket = try await service.offerPut(blob, from: system.endpoint)
    guard ticket.endpoint == service.id.endpoint, ticket.byteCount == blob.byteCount else {
      throw RPCError.invalidMessage
    }
    do {
      let receipt = try await system.transfers.transfer(ticket) {
        .source(try await FileSource(path: path, followLinks: true))
      }
      guard receipt.sha256 == blob.sha256, receipt.byteCount == blob.byteCount else {
        throw BlobStoreError.integrityMismatch
      }
    } catch let uncertain as CommitUnconfirmed {
      try Task.checkCancellation()
      guard uncertain.expected.sha256 == blob.sha256, uncertain.expected.byteCount == blob.byteCount,
        try await service.has(blob)
      else { throw uncertain }
    }
  }

  package func get(_ blob: BlobRef, to path: String) async throws {
    try Task.checkCancellation()
    let path = FilePath(path)
    guard try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true) == nil else {
      throw IndraError("Destination already exists: \(path)")
    }
    var failure = BlobStoreError.unavailable
    for host in await hosts(for: blob) {
      try Task.checkCancellation()
      let ticket: TransferTicket
      do {
        let service = try BlobService.resolve(id: host.registration.address, using: system)
        ticket = try await service.offerGet(blob, for: system.endpoint)
        guard ticket.endpoint == service.id.endpoint, ticket.byteCount == blob.byteCount else {
          throw BlobStoreError.integrityMismatch
        }
      } catch {
        if error as? BlobStoreError == .integrityMismatch { failure = .integrityMismatch }
        continue
      }
      do {
        _ = try await system.transfers.transfer(ticket) {
          .sink(try await BlobFileSink(path: path, expected: blob, journal: journal, publication: .createOnly))
        }
        return
      } catch let error as CommitUnconfirmed {
        // The local destination was published. Retrying here would race that publication.
        throw error
      } catch let error as FileSystemError {
        throw error
      } catch let error as Errno {
        throw error
      } catch BlobStoreError.integrityMismatch {
        failure = .integrityMismatch
      } catch {
        try Task.checkCancellation()
      }
    }
    try Task.checkCancellation()
    throw failure
  }
}
