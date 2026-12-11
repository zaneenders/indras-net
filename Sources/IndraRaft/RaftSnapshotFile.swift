import Crypto
import Foundation
import IndraRuntime
import NIOCore
import OrderedCollections
import RaftCore
import _NIOFileSystem

struct RaftSnapshotFile: Sendable {
  // The header is followed by retired voters, values, receipts, blob records, job rows, and the footer.
  static let formatVersion = 7
  private static let bufferBytes = 64 * 1024
  // Values come from a bounded Raft command. Allow space for the snapshot envelope.
  private static let maximumRecordBytes = ReplicationLimits.maximumPayloadBytes + 4096
  static let checksumLength = SHA256.byteCount
  private static let footerBytes: Int64 = 40
  static let namePrefix = "raft-snapshot-"

  private struct Header: Codable {
    let version: Int
    let index: LogIndex
    let term: Term
    let membership: ClusterMembership
    let retiredVoterCount: Int
  }

  struct Boundary: Equatable, Sendable {
    let index: LogIndex
    let term: Term
    let membership: ClusterMembership

    // RaftCore tracks the boundary. Values and receipts live in the snapshot file.
    var consensusSnapshot: RaftSnapshot {
      RaftSnapshot(
        lastIncludedIndex: index, lastIncludedTerm: term, applicationState: Data(), requests: [],
        membership: membership)
    }
  }

  struct Image: Codable, Equatable, Sendable {
    let id: UUID
    let length: Int64
    let checksum: Data

    var name: String { RaftSnapshotFile.namePrefix + id.uuidString }
  }

  struct Receipt: Codable, Sendable {
    let id: UUID
    let result: RaftReceipt
  }

  let image: Image
  let boundary: Boundary
  let stateGeneration: LogIndex
  let valueCount: Int
  let receiptCount: Int
  let entriesOffset: Int64
  let blobCount: Int
  let catalogGeneration: LogIndex

  private var entriesEnd: Int64 { image.length - Self.footerBytes }

  static func inspectFormat(at path: FilePath) async throws -> Int {
    struct Version: Decodable { let version: Int }
    return try await FileSystem.shared.withFileHandle(
      forReadingAt: path, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { file in
      let info = try await file.info()
      guard info.type == .regular else { throw RaftServiceError.invalidState }
      var reader = Reader(file: file, offset: 0, end: info.size)
      let header = try await reader.read(Version.self)
      guard header.version > 0 else { throw RaftServiceError.invalidState }
      return header.version
    }
  }

  static func read(_ image: Image, from file: ReadFileHandle, version: Int) async throws -> Self {
    let info = try await file.info()
    guard image.length > footerBytes, info.type == .regular, info.size == image.length,
      image.checksum.count == checksumLength
    else { throw RaftServiceError.invalidState }
    let end = image.length - footerBytes
    var footer = try await file.readChunk(fromAbsoluteOffset: end, length: .bytes(footerBytes))
    guard let values = footer.readInteger(as: UInt64.self), let receipts = footer.readInteger(as: UInt64.self),
      let generation = footer.readInteger(as: LogIndex.self),
      let blobs = footer.readInteger(as: UInt64.self), let catalogGeneration = footer.readInteger(as: LogIndex.self),
      let valueCount = Int(exactly: values), let receiptCount = Int(exactly: receipts),
      let blobCount = Int(exactly: blobs), values <= UInt64(end / 5),
      receipts <= UInt64(end / 5) - values, blobs <= UInt64(end / 5) - values - receipts
    else { throw RaftServiceError.invalidState }
    var reader = Reader(file: file, offset: 0, end: end)
    let boundary = try await reader.readBoundary(version: version)
    guard generation <= boundary.index, catalogGeneration <= boundary.index, (blobs == 0) == (catalogGeneration == 0)
    else { throw RaftServiceError.invalidState }
    try boundary.consensusSnapshot.validate()
    return Self(
      image: image, boundary: boundary, stateGeneration: generation, valueCount: valueCount, receiptCount: receiptCount,
      entriesOffset: reader.offset, blobCount: blobCount, catalogGeneration: catalogGeneration)
  }

  static func verifyChecksum(_ image: Image, from file: ReadFileHandle) async throws {
    var hash = SHA256()
    var length: Int64 = 0
    for try await chunk in file.readChunks(in: 0..<image.length, chunkLength: .bytes(Int64(bufferBytes))) {
      hash.update(bytes: chunk.readableBytesSpan)
      length += Int64(chunk.readableBytes)
    }
    guard length == image.length, Data(hash.finalize()) == image.checksum else {
      throw RaftServiceError.invalidState
    }
  }

  func readEntries(from file: ReadFileHandle, version: Int) async throws -> Reader {
    var reader = Reader(file: file, offset: 0, end: entriesEnd)
    guard try await reader.readBoundary(version: version) == boundary else { throw RaftServiceError.invalidState }
    return reader
  }

  static func upgradeV6(
    _ image: Image, at index: LogIndex, from file: ReadFileHandle, to draft: Draft
  ) async throws -> Image {
    let version = 6
    let source = try await read(image, from: file, version: version)
    guard source.boundary.index == index else { throw RaftServiceError.invalidState }
    try await verifyChecksum(image, from: file)
    var reader = try await source.readEntries(from: file, version: version)
    var writer = Writer(draft: draft)
    try await writer.writeBoundary(source.boundary, version: formatVersion)
    for _ in 0..<source.valueCount {
      try await writer.write(reader.read(RaftSnapshotValue.self))
    }
    for _ in 0..<source.receiptCount {
      try await writer.write(reader.read(Receipt.self))
    }
    for _ in 0..<source.blobCount {
      try await writer.write(reader.read(BlobReplicas.self))
    }
    while !reader.isAtEnd {
      let entry = try await reader.read(JobSnapshotRow.self)
      try RaftStorage.validateSnapshotJob(entry)
      try await writer.write(entry)
    }
    return try await writer.finish(
      values: source.valueCount, receipts: source.receiptCount, blobs: source.blobCount,
      stateGeneration: source.stateGeneration, catalogGeneration: source.catalogGeneration)
  }

  @concurrent func page(from file: ReadFileHandle, cursor: RaftSnapshotCursor?, limit: Int) async throws
    -> RaftSnapshotPage
  {
    let current = cursor ?? RaftSnapshotCursor(index: boundary.index, byteOffset: entriesOffset, recordOffset: 0)
    let start = current.recordOffset
    guard current.index == boundary.index else { throw RaftServiceError.snapshotChanged }
    guard (0..<max(valueCount, 1)).contains(start), (entriesOffset...entriesEnd).contains(current.byteOffset),
      (current.byteOffset == entriesOffset) == (start == 0)
    else { throw RaftServiceError.invalidState }
    let end = start + min(limit, valueCount - start)
    var reader = Reader(file: file, offset: current.byteOffset, end: entriesEnd)
    var values: [RaftSnapshotValue] = []
    var nextOffset = reader.offset
    for _ in start..<end {
      let record = try await reader.read(RaftSnapshotValue.self)
      if reader.offset - current.byteOffset > RaftStorage.readPageBytes && !values.isEmpty { break }
      values.append(record)
      nextOffset = reader.offset
    }
    let recordOffset = start + values.count
    let next =
      recordOffset < valueCount
      ? RaftSnapshotCursor(index: boundary.index, byteOffset: nextOffset, recordOffset: recordOffset) : nil
    return RaftSnapshotPage(
      cursor: current, term: boundary.term, configuration: .init(membership: boundary.membership),
      receiptCount: receiptCount, valueCount: valueCount, values: values, nextCursor: next)
  }

  struct Draft: Sendable {
    let id: UUID
    let file: ReadWriteFileHandle
    private(set) var length: Int64 = 0
    private var hash = SHA256()

    init(id: UUID, file: ReadWriteFileHandle) {
      self.id = id
      self.file = file
    }

    mutating func append(_ bytes: ByteBuffer) async throws {
      let size = Int64(bytes.readableBytes)
      guard size <= Int64.max - length,
        try await file.write(contentsOf: bytes.readableBytesView, toAbsoluteOffset: length) == size
      else { throw RaftServiceError.invalidState }
      hash.update(bytes: bytes.readableBytesSpan)
      length += size
    }

    func image() -> Image {
      Image(id: id, length: length, checksum: Data(hash.finalize()))
    }
  }

  struct Writer {
    private var draft: Draft
    private var buffer = ByteBuffer()
    private let encoder = JSONEncoder()

    var offset: Int64 { draft.length + Int64(buffer.readableBytes) }

    init(draft: Draft) {
      self.draft = draft
      encoder.outputFormatting = [.sortedKeys]
    }

    mutating func writeBoundary(_ boundary: Boundary, version: Int) async throws {
      try await writeHeader(boundary, version: version)
      for peer in boundary.membership.retiredVoters { try await write(peer) }
    }

    mutating func writeHeader(_ boundary: Boundary, version: Int) async throws {
      try await write(
        Header(
          version: version, index: boundary.index, term: boundary.term,
          membership: boundary.membership.snapshotConfiguration,
          retiredVoterCount: boundary.membership.retiredVoters.count))
    }

    mutating func write(_ record: some Encodable) async throws {
      let bytes = try encoder.encode(record)
      guard !bytes.isEmpty, bytes.count <= maximumRecordBytes else { throw RaftServiceError.invalidState }
      if buffer.readableBytes + 4 + bytes.count > bufferBytes { try await flush() }
      buffer.writeInteger(UInt32(bytes.count))
      buffer.writeBytes(bytes)
    }

    mutating func finish(
      values: Int, receipts: Int, blobs: Int, stateGeneration: LogIndex, catalogGeneration: LogIndex
    ) async throws -> Image {
      buffer.writeInteger(UInt64(values))
      buffer.writeInteger(UInt64(receipts))
      buffer.writeInteger(stateGeneration)
      buffer.writeInteger(UInt64(blobs))
      buffer.writeInteger(catalogGeneration)
      try await flush()
      return draft.image()
    }

    private mutating func flush() async throws {
      if buffer.readableBytes > 0 {
        try Task.checkCancellation()
        try await draft.append(buffer)
        buffer.clear()
      }
    }
  }

  struct Reader {
    private let file: ReadFileHandle
    private let end: Int64
    private let decoder = JSONDecoder()
    private(set) var offset: Int64
    private var buffer = ByteBuffer()

    fileprivate init(file: ReadFileHandle, offset: Int64, end: Int64) {
      self.file = file
      self.offset = offset
      self.end = end
    }

    var isAtEnd: Bool { offset == end }

    mutating func readBoundary(version: Int) async throws -> Boundary {
      let header = try await read(Header.self)
      let count = header.retiredVoterCount
      guard header.version == version, count >= 0, Int64(count) <= (end - offset) / 5 else {
        throw RaftServiceError.invalidState
      }
      var retired: OrderedSet<PeerId> = []
      for _ in 0..<count {
        let peer = try await read(String.self)
        guard retired.last.map({ $0 < peer }) ?? true else { throw RaftServiceError.invalidState }
        retired.append(peer)
      }
      guard header.membership.retiredVoters.isSubset(of: retired) else { throw RaftServiceError.invalidState }
      let membership = header.membership.includingRetirements(retired)
      guard ReplicationLimits.supports(membership) else { throw RaftServiceError.invalidState }
      return Boundary(index: header.index, term: header.term, membership: membership)
    }

    mutating func read<T: Decodable>(_ type: T.Type) async throws -> T {
      let bytes = try await frame()
      do {
        return try decoder.decode(type, from: Data(bytes.readableBytesView))
      } catch {
        throw RaftServiceError.invalidState
      }
    }

    private mutating func frame() async throws -> ByteBuffer {
      var prefix = try await take(4)
      guard let size = prefix.readInteger(as: UInt32.self), (1...UInt32(maximumRecordBytes)).contains(size) else {
        throw RaftServiceError.invalidState
      }
      return try await take(Int(size))
    }

    private mutating func take(_ size: Int) async throws -> ByteBuffer {
      guard Int64(size) <= end - offset else { throw RaftServiceError.invalidState }
      if size > buffer.readableBytes {
        try Task.checkCancellation()
        buffer = try await file.readChunk(
          fromAbsoluteOffset: offset, length: .bytes(min(end - offset, Int64(max(size, bufferBytes)))))
      }
      guard let bytes = buffer.readSlice(length: size) else { throw RaftServiceError.invalidState }
      offset += Int64(size)
      return bytes
    }
  }
}
