import Foundation
import NIOCore
import TCPActorSystem

// Only the ticket and the boundaries of the concatenated values travel on the RPC connection.
struct RaftBodyTransfer: Codable, Sendable {
  static let timeout: Duration = .seconds(3)
  let ticket: TransferTicket
  let lengths: [Int]

  static func offer(_ bodies: ValueBodies, to peer: ActorEndpoint, using transfers: DataTransfers) async throws -> Self
  {
    var bytes = ByteBuffer()
    var lengths: [Int] = []
    for body in bodies.values {
      lengths.append(body.count)
      bytes.writeBytes(body)
    }
    let source = Source(bytes: bytes)
    let ticket = try await transfers.offer(to: peer, byteCount: Int64(bytes.readableBytes)) { .source(source) }
    return Self(ticket: ticket, lengths: lengths)
  }

  func receive(using transfers: DataTransfers, beforeReceive: (@Sendable () async -> Void)?) async throws -> [Data] {
    guard (1...Int64(ReplicationLimits.maximumPayloadBytes)).contains(ticket.byteCount) else {
      throw RPCError.invalidMessage
    }
    var remaining = Int(ticket.byteCount)
    for length in lengths {
      guard length > 0, length <= remaining else { throw RPCError.invalidMessage }
      remaining -= length
    }
    guard remaining == 0 else { throw RPCError.invalidMessage }

    let sink = Sink()
    _ = try await transfers.transfer(ticket) {
      await beforeReceive?()
      return .sink(sink)
    }
    var bytes = await sink.bytes
    return try lengths.map { length in
      guard let slice = bytes.readSlice(length: length) else { throw RPCError.invalidMessage }
      return Data(slice.readableBytesView)
    }
  }

  private struct Source: DataSource {
    let bytes: ByteBuffer

    func read(at offset: Int64, maximumBytes: Int) throws -> ByteBuffer {
      let start = Int(offset)
      guard let slice = bytes.getSlice(at: start, length: min(maximumBytes, bytes.readableBytes - start)) else {
        throw RPCError.invalidMessage
      }
      return slice
    }

    func close() {}
  }

  private actor Sink: DataSink {
    var bytes = ByteBuffer()

    func write(_ chunk: ByteBuffer, at offset: Int64) throws {
      guard offset == bytes.readableBytes else { throw RPCError.invalidMessage }
      bytes.writeImmutableBuffer(chunk)
    }

    func commit(receipt: TransferReceipt) {}
    func abort() {}
  }
}
