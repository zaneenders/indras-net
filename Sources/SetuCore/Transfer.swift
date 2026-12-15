import Crypto
public import Foundation
public import NIOCore

public protocol DataSource: Sendable {
  func read(at offset: Int64, maximumBytes: Int) async throws -> ByteBuffer
  func close() async
}

public protocol DataSink: Sendable {
  func write(_ bytes: ByteBuffer, at offset: Int64) async throws
  /// The receiver computed and matched this receipt against the sender before requesting publication.
  func commit(receipt: TransferReceipt) async throws
  func abort() async
}

public enum TransferBody: Sendable {
  case source(any DataSource)
  case sink(any DataSink)
}

public struct TransferReceipt: Codable, Sendable, Equatable {
  public let id: UUID
  public let byteCount: Int64
  public let sha256: String

  public init(id: UUID, byteCount: Int64, sha256: String) {
    self.id = id
    self.byteCount = byteCount
    self.sha256 = sha256
  }
}

public struct TransferError: Error, CustomStringConvertible, Sendable {
  public let description: String

  public init(_ description: String) { self.description = description }
}

/// A sink published the destination but could not confirm its durability.
public struct UnconfirmedPublication: Error, CustomStringConvertible, Sendable {
  public let description: String
  public init(detail: String) { self.description = "Publication durability unconfirmed: " + detail }
}

public struct CommitUnconfirmed: Error, CustomStringConvertible, Sendable {
  public let expected: TransferReceipt
  public init(expected: TransferReceipt) { self.expected = expected }
  public var description: String { "Commit unconfirmed for transfer \(expected.id)" }
}

/// One ordered stream. Callers open and publish storage, and supply their own framing.
public struct TransferStream: Sendable {
  public static let blockBytes = 256 * 1024
  public let byteCount: Int64
  public private(set) var offset: Int64 = 0
  private var digest = SHA256()

  public init(byteCount: Int64) throws {
    guard byteCount >= 0 else { throw TransferError("Negative transfer length") }
    self.byteCount = byteCount
  }

  public var remaining: Int64 { byteCount - offset }

  /// Reject gaps, repeats, oversized frames and surplus bytes before advancing the hash.
  public mutating func append(_ bytes: ByteBuffer, at position: Int64) throws {
    let count = bytes.readableBytes
    guard position == offset, (1...Self.blockBytes).contains(count), Int64(count) <= remaining else {
      throw TransferError("Invalid transfer block")
    }
    digest.update(bytes: bytes.readableBytesSpan)
    offset += Int64(count)
  }

  public consuming func finish() throws -> String {
    guard remaining == 0 else { throw TransferError("Incomplete transfer") }
    return digest.finalize().map { byte in
      let digits = String(byte, radix: 16)
      return byte < 16 ? "0" + digits : digits
    }.joined()
  }

  public consuming func receipt(id: UUID) throws -> TransferReceipt {
    try TransferReceipt(id: id, byteCount: byteCount, sha256: finish())
  }

  /// A new sender hashes the prefix locally. The full receipt still detects changes
  /// to bytes retained by the receiver across a reconnect.
  public mutating func restorePrefix(from source: any DataSource, through end: Int64) async throws {
    guard offset == 0, end >= 0, end <= byteCount else { throw TransferError("Invalid resume offset") }
    while offset < end {
      try Task.checkCancellation()
      let count = Int(min(end - offset, Int64(Self.blockBytes)))
      let bytes = try await source.read(at: offset, maximumBytes: count)
      guard (1...count).contains(bytes.readableBytes) else { throw TransferError("Source size changed") }
      try append(bytes, at: offset)
    }
  }

  /// Verifies both ends of the range and limits in-flight memory to one block plus the transport's buffers.
  public mutating func send(
    from source: any DataSource, limit: TransferRate?,
    write: (ByteBuffer, Int64) async throws -> Void
  ) async throws {
    var deadline = ContinuousClock.now
    while remaining > 0 {
      try Task.checkCancellation()
      let count = Int(min(remaining, Int64(Self.blockBytes)))
      let bytes = try await source.read(at: offset, maximumBytes: count)
      guard (1...count).contains(bytes.readableBytes) else { throw TransferError("Source size changed") }
      try append(bytes, at: offset)
      if let limit {
        deadline += limit.delay(bytes: bytes.readableBytes)
        try await Task.sleep(until: deadline, clock: .continuous)
        deadline = max(deadline, .now)
      }
      try await write(bytes, offset)
    }
    try Task.checkCancellation()
    guard try await source.read(at: offset, maximumBytes: 1).readableBytes == 0 else {
      throw TransferError("Source exceeds offered size")
    }
  }
}

/// Limit each bulk sender. A full block at the minimum rate stays below the transport idle timeout.
public struct TransferRate: Sendable {
  public let bytesPerSecond: Int64

  public init(bytesPerSecond: Int64) throws {
    guard bytesPerSecond >= 16 * 1024 else { throw TransferError("Expected at least 16384 bytes per second") }
    self.bytesPerSecond = bytesPerSecond
  }

  func delay(bytes: Int) -> Duration {
    .nanoseconds(Int64(bytes) * 1_000_000_000 / bytesPerSecond)
  }
}
