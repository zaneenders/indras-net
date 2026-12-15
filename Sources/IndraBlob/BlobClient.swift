import Crypto
import Distributed
package import Foundation
package import IndraRuntime
import SetuCore
import SystemPackage
import TCPActorSystem
import _NIOFileSystem

package struct BlobClient: BlobStore, OwnedBlobStore {
  private let receptionist: Receptionist
  private let system: TCPActorSystem
  private let key: ServiceKey<BlobService>
  private let journal: StagingJournal
  private let catalog: any BlobCatalog

  package init(context: ServiceContext) async throws {
    receptionist = context.receptionist
    system = context.actorSystem
    key = BlobService.serviceKey(storeID: context.storeID)
    let config = try await absolutePath(FilePath(context.configurationPath))
    journal = StagingJournal(parent: config.removingLastComponent())
    catalog = try await context.blobCatalog
  }

  package func replicas(of sha256: String) async throws -> BlobReplicas? {
    guard BlobRef.isValidSHA256(sha256) else { throw BlobStoreError.invalidReference }
    return try await catalog.replicas(of: sha256)
  }

  package func inventory(on nodeID: UUID, after cursor: StateCursor?, limit: Int) async throws -> BlobInventoryPage {
    try await catalog.inventory(on: nodeID, after: cursor, limit: limit)
  }

  private func hosts(for blob: BlobRef) async -> [DiscoveredService] {
    let hosts = await receptionist.services(for: key)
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
    return try await put(blob, copies: copies) { try await FileSource(path: path, followLinks: true) }
  }

  func put(_ blob: BlobRef, copies: Int, source: @escaping @Sendable () async throws -> any DataSource) async throws
    -> BlobRef
  {
    guard copies > 0 else { throw BlobStoreError.invalidCopyCount }
    let prior = try await catalog.replicas(of: blob.sha256)
    if let prior, prior.blob != blob { throw BlobStoreError.integrityMismatch }
    return try await distribute(blob, copies: copies, prior: prior, source: source)
  }

  package func repair(sha256: String) async throws -> BlobRef {
    guard let prior = try await replicas(of: sha256) else { throw BlobStoreError.unavailable }
    return try await distribute(prior.blob, copies: prior.targetCopies, prior: prior, source: nil)
  }

  private func distribute(
    _ blob: BlobRef, copies: Int, prior: BlobReplicas?,
    source: (@Sendable () async throws -> any DataSource)?
  ) async throws -> BlobRef {
    let hosts = await hosts(for: blob)
    guard !hosts.isEmpty else { throw BlobStoreError.insufficientCopies }
    let recorded = Set(prior?.nodeIDs ?? [])
    var target = prior?.targetCopies ?? 0
    var confirmed: Set<UUID> = []
    var donor: UUID?
    // With no original file, find a healthy seed before repairing a higher-ranked host.
    if source == nil {
      for host in hosts {
        try Task.checkCancellation()
        let service = try BlobService.resolve(id: host.registration.address, using: system)
        if (try? await service.has(blob)) == true {
          donor = host.node.id
          break
        }
      }
      try Task.checkCancellation()
      guard donor != nil else { throw BlobStoreError.unavailable }
    }
    var retrying = false
    for host in hosts where !confirmed.contains(host.node.id) {
      try Task.checkCancellation()
      if retrying { system.transfers.monitor.recordRetry() }
      do {
        let service = try BlobService.resolve(id: host.registration.address, using: system)
        try await store(blob, from: source, donor: donor, on: service)
      } catch {
        try Task.checkCancellation()
        retrying = true
        continue
      }
      retrying = false
      donor = host.node.id
      if !recorded.contains(host.node.id) || target < copies {
        try await catalog.record(blob, on: host.node.id, targetCopies: copies)
        target = max(target, copies)
      }
      confirmed.insert(host.node.id)
      if confirmed.count == copies { return blob }
    }
    throw BlobStoreError.insufficientCopies
  }

  private func store(
    _ blob: BlobRef, from source: (@Sendable () async throws -> any DataSource)?, donor: UUID?, on service: BlobService
  ) async throws {
    do {
      if try await service.has(blob) { return }
    } catch BlobStoreError.integrityMismatch {
      // Re-uploading a verified source repairs a damaged copy.
    } catch RPCError.timedOut {
      // A large existing copy can take longer to hash than a control RPC allows.
      try Task.checkCancellation()
    }
    if let donor {
      do {
        try await replicate(blob, from: donor, on: service)
        return
      } catch {
        try Task.checkCancellation()
        // A lost poll response may follow a durable rename. Check before another upload.
        if (try? await service.has(blob)) == true { return }
        guard source != nil else { throw error }
        system.transfers.monitor.recordRetry()
      }
    }
    guard let source else { throw BlobStoreError.unavailable }
    let ticket = try await service.offerPut(blob, from: system.endpoint)
    guard ticket.kind == .blob, ticket.endpoint == service.id.endpoint, ticket.byteCount == blob.byteCount else {
      throw RPCError.invalidMessage
    }
    do {
      let receipt = try await system.transfers.transfer(ticket, resume: nil) {
        .source(try await source())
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

  private func replicate(_ blob: BlobRef, from donor: UUID, on service: BlobService) async throws {
    let id = try await service.replicate(blob, from: donor)
    do {
      var delay = Duration.milliseconds(20)
      let stallLimit = Duration.seconds(180)
      var deadline = ContinuousClock.now + stallLimit
      var received: Int64 = 0
      while ContinuousClock.now < deadline {
        try Task.checkCancellation()
        switch try await service.pollReplica(id) {
        case .running(let bytes):
          guard bytes >= received, bytes <= blob.byteCount else { throw RPCError.invalidMessage }
          if bytes > received { deadline = .now + stallLimit }
          received = bytes
        case .complete(let receipt):
          guard receipt.id == id, receipt.sha256 == blob.sha256, receipt.byteCount == blob.byteCount else {
            throw BlobStoreError.integrityMismatch
          }
          return
        }
        try await Task.sleep(for: delay)
        delay = min(.seconds(1), delay * 2)
      }
      throw RPCError.timedOut
    } catch {
      await withTaskCancellationShield { try? await service.cancelReplica(id) }
      throw error
    }
  }

  package func get(_ blob: BlobRef, to path: String) async throws {
    try Task.checkCancellation()
    let path = FilePath(path)
    guard try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true) == nil else {
      throw IndraError("Destination already exists: \(path)")
    }
    try await get(blob) {
      try await BlobFileSink(path: path, expected: blob, journal: journal, publication: .createOnly)
    }
  }

  func get(_ blob: BlobRef, sink: @escaping @Sendable () async throws -> any DataSink) async throws {
    var failure = BlobStoreError.unavailable
    for (index, host) in await hosts(for: blob).enumerated() {
      try Task.checkCancellation()
      if index > 0 { system.transfers.monitor.recordRetry() }
      let ticket: TransferTicket
      let service: BlobService
      do {
        service = try BlobService.resolve(id: host.registration.address, using: system)
        ticket = try await service.offerGet(blob, for: system.endpoint)
        guard ticket.kind == .blob, ticket.endpoint == service.id.endpoint, ticket.byteCount == blob.byteCount else {
          throw BlobStoreError.integrityMismatch
        }
      } catch {
        if error as? BlobStoreError == .integrityMismatch { failure = .integrityMismatch }
        continue
      }
      do {
        _ = try await system.transfers.download(ticket, sink: try await sink()) {
          try await service.offerGet(blob, for: system.endpoint)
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

extension BlobClient {
  private func host(for id: UUID) async throws -> BlobService {
    let hosts = await receptionist.services(for: key)
    guard let host = hosts.first(where: { $0.node.id == id }) else { throw BlobStoreError.unavailable }
    return try BlobService.resolve(id: host.registration.address, using: system)
  }

  package func reference(on host: UUID, allocation: UUID, content: BlobRef) async throws -> OwnedBlobRef {
    let storageID = try await self.host(for: host).ownedStorageID()
    return OwnedBlobRef(host: host, storageID: storageID, allocation: allocation, content: content)
  }

  package func put(_ ref: OwnedBlobRef, from input: OwnedBlobSource, progress: @escaping BlobTransferProgress)
    async throws
  {
    let service = try await host(for: ref.host)
    if try await service.hasOwned(ref) { return }
    let ticket = try await service.offerOwnedPut(ref, from: system.endpoint)
    guard ticket.kind == .ownedBlob, ticket.endpoint == service.id.endpoint, ticket.byteCount == ref.content.byteCount
    else {
      throw RPCError.invalidMessage
    }
    do {
      let receipt = try await system.transfers.transfer(ticket, resume: nil) {
        let source: any DataSource
        switch input {
        case .file(let path): source = try await FileSource(path: FilePath(path), followLinks: false)
        case .read(let read): source = CallerSource(readBytes: read)
        }
        return .source(ProgressSource(source: source, progress: progress))
      }
      guard receipt.sha256 == ref.content.sha256, receipt.byteCount == ref.content.byteCount else {
        throw BlobStoreError.integrityMismatch
      }
    } catch {
      // A concurrent retry may have published the same immutable allocation first.
      try Task.checkCancellation()
      guard try await service.hasOwned(ref) else { throw error }
    }
  }

  package func get(_ ref: OwnedBlobRef, to path: String, progress: @escaping BlobTransferProgress) async throws {
    try await get(ref) {
      let sink = try await BlobFileSink(
        path: FilePath(path), expected: ref.content, journal: journal, publication: .createOnly)
      return ProgressSink(sink: sink, progress: progress)
    }
  }

  func get(_ ref: OwnedBlobRef, sink: @escaping @Sendable () async throws -> any DataSink) async throws {
    let service = try await host(for: ref.host)
    let ticket = try await service.offerOwnedGet(ref, for: system.endpoint)
    guard ticket.kind == .ownedBlob, ticket.endpoint == service.id.endpoint, ticket.byteCount == ref.content.byteCount
    else {
      throw RPCError.invalidMessage
    }
    _ = try await system.transfers.download(ticket, sink: try await sink()) {
      try await service.offerOwnedGet(ref, for: system.endpoint)
    }
  }

  package func release(_ ref: OwnedBlobRef) async throws {
    try await host(for: ref.host).releaseOwned(ref)
  }
}
