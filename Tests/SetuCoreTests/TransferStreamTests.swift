import Foundation
import NIOCore
import Testing

@testable import SetuCore

struct TransferStreamTests {
  @Test func verifiesSlicesAndExactLengths() async throws {
    var bytes = ByteBuffer(string: "ignoreabc")
    bytes.moveReaderIndex(forwardBy: 6)
    let source = BufferSource(bytes: bytes)
    let id = UUID()
    var stream = try TransferStream(byteCount: 3)
    try await stream.send(from: source, limit: nil) { chunk, end in
      #expect(chunk == ByteBuffer(string: "abc"))
      #expect(end == 3)
    }
    let receipt = try stream.receipt(id: id)
    #expect(receipt.id == id)
    #expect(receipt.byteCount == 3)
    #expect(receipt.sha256 == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
    for length in [0, 2, 4, Int64.max] {
      await #expect(throws: TransferError.self) {
        var invalid = try TransferStream(byteCount: length)
        try await invalid.send(from: source, limit: nil) { _, _ in }
      }
    }
    let empty = try TransferStream(byteCount: 0)
    #expect(try empty.finish() == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
  }

  @Test func rejectsGapsOverrunsAndTruncationWithoutAdvancing() throws {
    #expect(throws: TransferError.self) { try TransferStream(byteCount: -1) }
    var stream = try TransferStream(byteCount: Int64(TransferStream.blockBytes + 1))
    try stream.append(ByteBuffer(string: "a"), at: 0)
    for offset in [Int64(0), 2, -1] {
      #expect(throws: TransferError.self) { try stream.append(ByteBuffer(string: "b"), at: offset) }
    }
    #expect(throws: TransferError.self) { try stream.append(ByteBuffer(), at: 1) }
    let large = ByteBuffer(repeating: 1, count: TransferStream.blockBytes + 1)
    #expect(throws: TransferError.self) { try stream.append(large, at: 1) }
    #expect(stream.offset == 1)
    #expect(throws: TransferError.self) { try stream.finish() }
    try stream.append(ByteBuffer(repeating: 1, count: TransferStream.blockBytes), at: 1)
    #expect(throws: TransferError.self) { try stream.append(ByteBuffer(string: "c"), at: stream.offset) }
    #expect(stream.remaining == 0)
  }

  @Test func stagedWindowIsOnlyReadableAfterCommit() async throws {
    #expect(throws: TransferError.self) { try BufferSink(length: 2, maximum: 1) }
    #expect(throws: TransferError.self) { try BufferSink(length: -1, maximum: 1) }
    let sink = try BufferSink(length: 2, maximum: 2)
    let receipt = TransferReceipt(id: UUID(), byteCount: 2, sha256: "digest")
    try await sink.write(ByteBuffer(string: "a"), at: 0)
    await #expect(throws: TransferError.self) { try await sink.bytes() }
    await #expect(throws: TransferError.self) { try await sink.commit(receipt: receipt) }
    await #expect(throws: TransferError.self) { try await sink.write(ByteBuffer(string: "b"), at: 0) }
    try await sink.write(ByteBuffer(string: "b"), at: 1)
    try await sink.commit(receipt: receipt)
    #expect(try await sink.bytes() == ByteBuffer(string: "ab"))
    let interrupted = try BufferSink(length: 1, maximum: 1)
    try await interrupted.write(ByteBuffer(string: "a"), at: 0)
    await interrupted.abort()
    await #expect(throws: TransferError.self) { try await interrupted.bytes() }
  }

  @Test func rateBoundsAndCancellation() async throws {
    #expect(throws: TransferError.self) { try TransferRate(bytesPerSecond: 16_383) }
    let rate = try TransferRate(bytesPerSecond: 16_384)
    #expect(rate.delay(bytes: TransferStream.blockBytes) == .seconds(16))
    let task = Task {
      let source = BufferSource(bytes: ByteBuffer(repeating: 0, count: 16_384))
      var stream = try TransferStream(byteCount: 16_384)
      try await stream.send(from: source, limit: rate) { _, _ in Issue.record("Sent cancelled bytes") }
    }
    task.cancel()
    await #expect(throws: CancellationError.self) { try await task.value }
  }

  @Test func tracksProgressAndBoundsRecentOutcomes() async throws {
    let monitor = TransferMonitor()
    monitor.recordRetry()
    for n in 0..<36 {
      let id = UUID()
      let receipt = TransferReceipt(id: id, byteCount: 3, sha256: "abc")
      do {
        _ = try await monitor.track(id: id, peer: "peer", kind: .blob, direction: .send, total: 3) { update in
          update(2)
          update(1)
          update(4)
          let active = try #require(monitor.snapshot().active.first)
          #expect(active.bytes == 2 && active.total == 3 && active.state == .running)
          #expect(active.bytesPerSecond > 0)
          switch n {
          case 33: throw TransferError("failed")
          case 34: throw CancellationError()
          case 35: throw CommitUnconfirmed(expected: receipt)
          default: update(3)
          }
          return receipt
        }
      } catch  where n >= 33 {}
    }
    let snapshot = monitor.snapshot()
    #expect(snapshot.active.isEmpty && snapshot.recent.count == 32)
    #expect(snapshot.sentBytes == 105 && snapshot.receivedBytes == 0)
    #expect(snapshot.retries == 1 && snapshot.completed == 33)
    #expect(snapshot.unconfirmed == 1 && snapshot.failed == 1 && snapshot.cancelled == 1)
    #expect(snapshot.recent.prefix(3).map(\.state) == [.unconfirmed, .cancelled, .failed])
    let decoded = try JSONDecoder().decode(TransferSnapshot.self, from: JSONEncoder().encode(snapshot))
    #expect(decoded.recent.first?.id == snapshot.recent.first?.id)
  }
}
