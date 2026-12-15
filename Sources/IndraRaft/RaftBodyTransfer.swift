import Foundation
import NIOCore
import SetuCore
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
    let source = BufferSource(bytes: bytes)
    let ticket = try await transfers.offer(to: peer, byteCount: Int64(bytes.readableBytes), kind: .raftValue) {
      .source(source)
    }
    return Self(ticket: ticket, lengths: lengths)
  }

  func receive(using transfers: DataTransfers, beforeReceive: (@Sendable () async -> Void)?) async throws -> [Data] {
    guard ticket.kind == .raftValue, (1...Int64(ReplicationLimits.maximumPayloadBytes)).contains(ticket.byteCount)
    else {
      throw RPCError.invalidMessage
    }
    var remaining = Int(ticket.byteCount)
    for length in lengths {
      guard length > 0, length <= remaining else { throw RPCError.invalidMessage }
      remaining -= length
    }
    guard remaining == 0 else { throw RPCError.invalidMessage }

    let sink = try BufferSink(length: Int(ticket.byteCount), maximum: ReplicationLimits.maximumPayloadBytes)
    _ = try await transfers.transfer(ticket, resume: nil) {
      await beforeReceive?()
      return .sink(sink)
    }
    var bytes = try await sink.bytes()
    return try lengths.map { length in
      guard let slice = bytes.readSlice(length: length) else { throw RPCError.invalidMessage }
      return Data(slice.readableBytesView)
    }
  }
}
