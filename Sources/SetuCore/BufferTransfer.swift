public import NIOCore

/// Offsets are relative to the readable slice, even when its reader index is nonzero.
public struct BufferSource: DataSource {
  private let bytes: ByteBuffer

  public init(bytes: ByteBuffer) { self.bytes = bytes }

  public func read(at offset: Int64, maximumBytes: Int) throws -> ByteBuffer {
    guard let start = Int(exactly: offset), (0...bytes.readableBytes).contains(start), maximumBytes > 0,
      let slice = bytes.getSlice(
        at: bytes.readerIndex + start, length: min(maximumBytes, bytes.readableBytes - start))
    else { throw TransferError("Invalid source range") }
    return slice
  }

  public func close() {}
}

/// A single bounded window. An interrupted or unverified prefix is never readable.
public actor BufferSink: DataSink {
  private let length: Int
  private var staging: ByteBuffer? = ByteBuffer()
  private var published: ByteBuffer?

  public init(length: Int, maximum: Int) throws {
    guard length >= 0, length <= maximum else { throw TransferError("Invalid window size") }
    self.length = length
  }

  public func write(_ chunk: ByteBuffer, at offset: Int64) throws {
    guard let count = staging?.readableBytes, offset == count, chunk.readableBytes <= length - count else {
      throw TransferError("Invalid window offset")
    }
    staging?.writeImmutableBuffer(chunk)
  }

  public func commit(receipt: TransferReceipt) throws {
    guard staging?.readableBytes == length, receipt.byteCount == length else {
      throw TransferError("Incomplete window")
    }
    published = staging
    staging = nil
  }

  public func abort() { staging = nil }

  public func bytes() throws -> ByteBuffer {
    guard let published else { throw TransferError("Window was not committed") }
    return published
  }
}
