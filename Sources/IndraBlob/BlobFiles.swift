import Crypto
import IndraRuntime
import NIOCore
import SystemPackage
import TCPActorSystem
import _NIOFileSystem

extension FileSource {
  func reference() async throws -> BlobRef {
    var hash = SHA256()
    var offset: Int64 = 0
    while offset < info.size {
      try Task.checkCancellation()
      let limit = Int(min(info.size - offset, 256 * 1_024))
      let chunk = try await read(at: offset, maximumBytes: limit)
      guard chunk.readableBytes > 0 else { throw BlobStoreError.integrityMismatch }
      hash.update(bytes: chunk.readableBytesSpan)
      offset += Int64(chunk.readableBytes)
    }
    guard try await read(at: offset, maximumBytes: 1).readableBytes == 0 else {
      throw BlobStoreError.integrityMismatch
    }
    return try BlobRef(sha256: hash.finalize().hexString, byteCount: offset)
  }
}

/// A concurrent publisher may already have linked the file while its directory sync is still pending.
func verifyPublishedBlob(at path: FilePath, expected: BlobRef) async throws {
  let source = try await FileSource(path: path, followLinks: false)
  defer { await source.close() }
  guard try await source.reference() == expected else { throw BlobStoreError.integrityMismatch }
  try await FileSystem.shared.withDirectoryHandle(
    atPath: path.removingLastComponent(), options: .init(followSymbolicLinks: true, closeOnExec: true)
  ) { try await $0.synchronize() }
}

struct BlobFileSink: DataSink {
  private let staged: StagedFile
  private let expected: BlobRef

  init(path: FilePath, expected: BlobRef, journal: StagingJournal, publication: StagedFile.Publication) async throws {
    self.expected = expected
    self.staged = try await StagedFile(path: path, publication: publication, journal: journal)
  }

  func write(_ bytes: ByteBuffer, at offset: Int64) async throws {
    try await staged.write(bytes, at: offset)
  }

  func commit(receipt: TransferReceipt) async throws {
    guard receipt.sha256 == expected.sha256, receipt.byteCount == expected.byteCount else {
      throw BlobStoreError.integrityMismatch
    }
    try await staged.commit()
  }

  func abort() async { await staged.abort() }
}

struct CallerSource: DataSource {
  let readBytes: @Sendable (Int64, Int) async throws -> ByteBuffer

  func read(at offset: Int64, maximumBytes: Int) async throws -> ByteBuffer {
    let bytes = try await readBytes(offset, maximumBytes)
    guard bytes.readableBytes <= maximumBytes else { throw BlobStoreError.integrityMismatch }
    return bytes
  }

  func close() async {}
}

struct ProgressSource: DataSource {
  let source: any DataSource
  let progress: BlobTransferProgress

  func read(at offset: Int64, maximumBytes: Int) async throws -> ByteBuffer {
    let bytes = try await source.read(at: offset, maximumBytes: maximumBytes)
    if bytes.readableBytes > 0 { try progress(offset + Int64(bytes.readableBytes)) }
    return bytes
  }

  func close() async { await source.close() }
}

struct ProgressSink: DataSink {
  let sink: BlobFileSink
  let progress: BlobTransferProgress

  func write(_ bytes: ByteBuffer, at offset: Int64) async throws {
    try await sink.write(bytes, at: offset)
    try progress(offset + Int64(bytes.readableBytes))
  }

  func commit(receipt: TransferReceipt) async throws { try await sink.commit(receipt: receipt) }
  func abort() async { await sink.abort() }
}
