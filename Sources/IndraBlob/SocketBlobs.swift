package import Foundation
package import IndraRuntime
import NIOCore
import SetuCore
import SystemPackage
import TCPActorSystem

private enum Operation: Codable, Sendable {
  case reference(UUID, UUID, BlobRef)
  case release(OwnedBlobRef)
  case put(BlobRef, Int)
  case repair(String)
  case putOwned(OwnedBlobRef)
  case get(BlobRef)
  case getOwned(OwnedBlobRef)
}

private struct Request: Codable, Sendable {
  let store: LocalStoreIdentity
  let operation: Operation
}

private enum Upload: Codable, Sendable {
  case read(Int64, Int)
  case complete(BlobRef)
}

// Offset-based reads allow another replica to restart a transfer without buffering a file.
private struct Relay: DataSource, DataSink {
  let session: LocalSession
  let expected: BlobRef

  func read(at offset: Int64, maximumBytes: Int) async throws -> ByteBuffer {
    try await session.send(Upload.read(offset, maximumBytes))
    let data = try await session.receiveBytes()
    guard data.readableBytes <= maximumBytes else { throw BlobStoreError.integrityMismatch }
    return data
  }

  func close() async {}

  func write(_ bytes: ByteBuffer, at offset: Int64) async throws {
    var frame = ByteBuffer()
    frame.writeInteger(offset)
    frame.writeImmutableBuffer(bytes)
    try await session.sendBytes(frame)
    guard try await session.receive(Bool.self) else { throw BlobStoreError.unavailable }
  }

  func commit(receipt: TransferReceipt) async throws {
    guard receipt.byteCount == expected.byteCount, receipt.sha256 == expected.sha256 else {
      throw BlobStoreError.integrityMismatch
    }
  }

  func abort() async {}
}

package struct SocketBlobs: BlobStore, OwnedBlobStore {
  private static let service = ApplicationService.blobs
  private let socket: String
  private let store: LocalStoreIdentity
  private let catalog: any BlobCatalog

  private let checkActive: @Sendable () async throws -> Void

  package init(
    socket: String, store: LocalStoreIdentity, catalog: any BlobCatalog,
    checkActive: @escaping @Sendable () async throws -> Void
  ) {
    self.checkActive = checkActive
    self.socket = socket
    self.store = store
    self.catalog = catalog
  }

  package static let install: ServiceInstaller = { context in
    let client = try await BlobClient(context: context)
    let store = LocalStoreIdentity(context: context)
    try await context.receptionist.registerSession(service) { (request: Request, session) in
      guard request.store == store else { throw BlobStoreError.unavailable }
      switch request.operation {
      case .reference(let host, let allocation, let content):
        try await session.send(client.reference(on: host, allocation: allocation, content: content))
      case .release(let ref):
        try await client.release(ref)
        try await session.send(true)
      case .repair(let sha256):
        try await session.send(client.repair(sha256: sha256))
      case .put(let ref, let copies):
        let result = try await client.put(ref, copies: copies) { Relay(session: session, expected: ref) }
        try await session.send(Upload.complete(result))
      case .putOwned(let ref):
        let relay = Relay(session: session, expected: ref.content)
        try await client.put(ref, from: .read(relay.read), progress: { _ in })
        try await session.send(Upload.complete(ref.content))
      case .get(let ref):
        try await client.get(ref) { Relay(session: session, expected: ref) }
        try await session.sendBytes(ByteBuffer())
      case .getOwned(let ref):
        try await client.get(ref) { Relay(session: session, expected: ref.content) }
        try await session.sendBytes(ByteBuffer())
      }
    }
  }

  private func run<T: Sendable>(
    _ operation: Operation, body: @escaping @Sendable (LocalSession) async throws -> T
  ) async throws -> T {
    try await checkActive()
    return try await LocalSession.open(
      socket: socket, service: Self.service, request: Request(store: store, operation: operation), run: body)
  }

  package func replicas(of sha256: String) async throws -> BlobReplicas? {
    guard BlobRef.isValidSHA256(sha256) else { throw BlobStoreError.invalidReference }
    return try await catalog.replicas(of: sha256)
  }

  package func inventory(on nodeID: UUID, after cursor: StateCursor?, limit: Int) async throws -> BlobInventoryPage {
    try await catalog.inventory(on: nodeID, after: cursor, limit: limit)
  }

  package func reference(on host: UUID, allocation: UUID, content: BlobRef) async throws -> OwnedBlobRef {
    try await run(.reference(host, allocation, content)) { try await $0.receive(OwnedBlobRef.self) }
  }

  package func release(_ ref: OwnedBlobRef) async throws {
    try await run(.release(ref)) { session in
      guard try await session.receive(Bool.self) else { throw BlobStoreError.unavailable }
    }
  }

  package func repair(sha256: String) async throws -> BlobRef {
    try await run(.repair(sha256)) { try await $0.receive(BlobRef.self) }
  }

  package func put(fileAt path: String, copies: Int) async throws -> BlobRef {
    guard copies > 0 else { throw BlobStoreError.invalidCopyCount }
    let source = try await FileSource(path: FilePath(path), followLinks: true)
    defer { await source.close() }
    let ref = try await source.reference()
    try await upload(.put(ref, copies), expected: ref, source: source, progress: { _ in })
    return ref
  }

  package func put(_ ref: OwnedBlobRef, from input: OwnedBlobSource, progress: @escaping BlobTransferProgress)
    async throws
  {
    let source: any DataSource
    switch input {
    case .file(let path): source = try await FileSource(path: FilePath(path), followLinks: false)
    case .read(let read): source = CallerSource(readBytes: read)
    }
    defer { await source.close() }
    try await upload(.putOwned(ref), expected: ref.content, source: source, progress: progress)
  }

  private func upload(
    _ operation: Operation, expected: BlobRef, source: any DataSource, progress: @escaping BlobTransferProgress
  ) async throws {
    try await run(operation) { session in
      while true {
        switch try await session.receive(Upload.self) {
        case .read(let offset, let limit):
          guard (0...expected.byteCount).contains(offset), (1...TransferStream.blockBytes).contains(limit) else {
            throw BlobStoreError.invalidReference
          }
          let bytes = try await source.read(at: offset, maximumBytes: limit)
          guard bytes.readableBytes <= limit, Int64(bytes.readableBytes) <= expected.byteCount - offset else {
            throw BlobStoreError.integrityMismatch
          }
          if bytes.readableBytes > 0 { try progress(offset + Int64(bytes.readableBytes)) }
          try await session.sendBytes(bytes)
        case .complete(let result):
          guard result == expected else { throw BlobStoreError.integrityMismatch }
          return
        }
      }
    }
  }

  package func get(_ blob: BlobRef, to path: String) async throws {
    try await download(.get(blob), expected: blob, path: path, progress: { _ in })
  }

  package func get(_ ref: OwnedBlobRef, to path: String, progress: @escaping BlobTransferProgress) async throws {
    try await download(.getOwned(ref), expected: ref.content, path: path, progress: progress)
  }

  private func download(
    _ operation: Operation, expected: BlobRef, path: String, progress: @escaping BlobTransferProgress
  ) async throws {
    let file = try await absolutePath(FilePath(path))
    let journal = StagingJournal(parent: file.removingLastComponent())
    try await journal.recover()
    let staged = try await StagedFile(path: file, publication: .createOnly, journal: journal)
    do {
      try await run(operation) { session in
        var stream = try TransferStream(byteCount: expected.byteCount)
        while true {
          var frame = try await session.receiveBytes()
          if frame.readableBytes == 0 { break }
          guard let offset = frame.readInteger(as: Int64.self) else { throw BlobStoreError.integrityMismatch }
          if offset == 0 { stream = try TransferStream(byteCount: expected.byteCount) }
          do { try stream.append(frame, at: offset) } catch { throw BlobStoreError.integrityMismatch }
          try await staged.write(frame, at: offset)
          try progress(stream.offset)
          try await session.send(true)
        }
        guard stream.remaining == 0, try stream.finish() == expected.sha256 else {
          throw BlobStoreError.integrityMismatch
        }
      }
      try await staged.commit()
    } catch {
      await staged.abort()
      throw error
    }
  }
}
