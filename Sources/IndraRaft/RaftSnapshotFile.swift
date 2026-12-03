import Crypto
import Foundation
import NIOCore
import RaftCore
import _NIOFileSystem

struct RaftSnapshotFile: Sendable {
  // Values and receipts come first for inspection. V2 appends job rows before the footer.
  private static let bufferBytes = 64 * 1024
  private static let footerBytes: Int64 = 16
  static let namePrefix = "raft-snapshot-"

  struct Boundary: Codable, Equatable, Sendable {
    private let version: Int
    let index: LogIndex
    let term: Term
    let membership: ClusterMembership

    init(index: LogIndex, term: Term, membership: ClusterMembership) {
      self.version = 2
      self.index = index
      self.term = term
      self.membership = membership
    }

    // RaftCore tracks the boundary. Values and receipts live in the snapshot file.
    var consensusSnapshot: RaftSnapshot {
      RaftSnapshot(
        lastIncludedIndex: index, lastIncludedTerm: term, applicationState: Data(), requests: [],
        membership: membership)
    }

    func validate() throws {
      guard (1...2).contains(version) else { throw RaftServiceError.invalidState }
      try consensusSnapshot.validate()
    }

    var supportsJobRows: Bool { version >= 2 }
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
  let valueCount: Int
  let receiptCount: Int
  let entriesOffset: Int64

  private var entriesEnd: Int64 { image.length - Self.footerBytes }

  static func read(_ image: Image, from file: ReadFileHandle) async throws -> Self {
    let info = try await file.info()
    guard image.length > footerBytes, info.type == .regular, info.size == image.length,
      image.checksum.count == InstallSnapshot.Args.checksumLength
    else { throw RaftServiceError.invalidState }
    let end = image.length - footerBytes
    var footer = try await file.readChunk(fromAbsoluteOffset: end, length: .bytes(footerBytes))
    guard let values = footer.readInteger(as: UInt64.self), let receipts = footer.readInteger(as: UInt64.self),
      let valueCount = Int(exactly: values), let receiptCount = Int(exactly: receipts),
      values <= UInt64(end / 5), receipts <= UInt64(end / 5) - values
    else { throw RaftServiceError.invalidState }
    var reader = Reader(file: file, offset: 0, end: end)
    let boundary = try await reader.read(Boundary.self)
    try boundary.validate()
    return Self(
      image: image, boundary: boundary, valueCount: valueCount, receiptCount: receiptCount,
      entriesOffset: reader.offset)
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

  func readEntries(from file: ReadFileHandle) async throws -> Reader {
    var reader = Reader(file: file, offset: 0, end: entriesEnd)
    guard try await reader.read(Boundary.self) == boundary else { throw RaftServiceError.invalidState }
    return reader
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
    for _ in start..<end {
      values.append(try await reader.read(RaftSnapshotValue.self))
    }
    let next =
      end < valueCount
      ? RaftSnapshotCursor(index: boundary.index, byteOffset: reader.offset, recordOffset: end) : nil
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

    mutating func write(_ record: some Encodable) async throws {
      let bytes = try encoder.encode(record)
      guard !bytes.isEmpty, bytes.count <= bufferBytes else { throw RaftServiceError.invalidState }
      if buffer.readableBytes + 4 + bytes.count > bufferBytes { try await flush() }
      buffer.writeInteger(UInt32(bytes.count))
      buffer.writeBytes(bytes)
    }

    mutating func finish(values: Int, receipts: Int) async throws -> Image {
      buffer.writeInteger(UInt64(values))
      buffer.writeInteger(UInt64(receipts))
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
      guard let size = prefix.readInteger(as: UInt32.self), (1...UInt32(bufferBytes)).contains(size) else {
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
