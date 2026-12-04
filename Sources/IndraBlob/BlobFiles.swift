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
