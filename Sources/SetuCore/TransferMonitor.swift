public import Foundation
import Synchronization

public enum TransferKind: String, Codable, Sendable {
  case file, blob, ownedBlob, raftValue, raftSnapshot
}

public struct TransferActivity: Codable, Sendable {
  public enum Direction: String, Codable, Sendable { case send, receive }
  public enum State: String, Codable, Sendable { case running, complete, failed, cancelled, unconfirmed }

  public let id: UUID
  public let peer: String
  public let kind: TransferKind
  public let direction: Direction
  public let state: State
  public let bytes: Int64
  public let total: Int64
  public let bytesPerSecond: Double
}

public struct TransferSnapshot: Codable, Sendable {
  public let sentBytes: UInt64
  public let receivedBytes: UInt64
  public let completed: UInt64
  public let failed: UInt64
  public let cancelled: UInt64
  public let unconfirmed: UInt64
  public let retries: UInt64
  public let active: [TransferActivity]
  public let recent: [TransferActivity]
}

/// Per-daemon counters. No paths, data, content hashes or error strings enter the monitor.
public final class TransferMonitor: Sendable {
  private struct Running: Sendable {
    let id: UUID
    let peer: String
    let kind: TransferKind
    let direction: TransferActivity.Direction
    let started: ContinuousClock.Instant
    let total: Int64
    var bytes: Int64

    func activity(state: TransferActivity.State, now: ContinuousClock.Instant) -> TransferActivity {
      let elapsed = started.duration(to: now).components
      let seconds = Double(elapsed.seconds) + Double(elapsed.attoseconds) / 1e18
      return TransferActivity(
        id: id, peer: peer, kind: kind, direction: direction, state: state, bytes: bytes, total: total,
        bytesPerSecond: Double(bytes) / max(seconds, 0.001))
    }
  }

  private struct Counters: Sendable {
    var sent: UInt64 = 0
    var received: UInt64 = 0
    var completed: UInt64 = 0
    var failed: UInt64 = 0
    var cancelled: UInt64 = 0
    var unconfirmed: UInt64 = 0
    var retries: UInt64 = 0
    var active: [UUID: Running] = [:]
    var recent: [TransferActivity] = []
  }

  private let counters = Mutex(Counters())

  public init() {}

  public func recordRetry() { counters.withLock { $0.retries &+= 1 } }

  public func track(
    id: UUID, peer: String, kind: TransferKind, direction: TransferActivity.Direction, total: Int64,
    operation: (_ progress: @Sendable (Int64) -> Void) async throws -> TransferReceipt
  ) async throws -> TransferReceipt {
    // A loopback transfer has one ticket but two local participants.
    let key = UUID()
    let running = Running(
      id: id, peer: String(peer.prefix(255)), kind: kind, direction: direction, started: .now, total: total, bytes: 0)
    try counters.withLock {
      guard total >= 0, $0.active.count < 256 else { throw TransferError("Transfer capacity reached") }
      $0.active[key] = running
    }
    do {
      let receipt = try await operation { [self] current in
        counters.withLock { stats in
          guard let previous = stats.active[key]?.bytes, current > previous, current <= total else { return }
          stats.active[key]?.bytes = current
          let increment = UInt64(current - previous)
          switch direction {
          case .send: stats.sent &+= increment
          case .receive: stats.received &+= increment
          }
        }
      }
      finish(key, state: .complete)
      return receipt
    } catch {
      let cancelled = error is CancellationError || Task.isCancelled
      finish(key, state: error is CommitUnconfirmed ? .unconfirmed : cancelled ? .cancelled : .failed)
      throw error
    }
  }

  private func finish(_ key: UUID, state: TransferActivity.State) {
    counters.withLock { stats in
      guard let stream = stats.active.removeValue(forKey: key) else { preconditionFailure() }
      switch state {
      case .running: preconditionFailure()
      case .complete: stats.completed &+= 1
      case .failed: stats.failed &+= 1
      case .cancelled: stats.cancelled &+= 1
      case .unconfirmed: stats.unconfirmed &+= 1
      }
      if stats.recent.count == 32 { stats.recent.removeFirst() }
      stats.recent.append(stream.activity(state: state, now: .now))
    }
  }

  public func receivedBytes(for id: UUID) -> Int64 {
    counters.withLock { stats in
      stats.active.values.first { $0.id == id && $0.direction == .receive }?.bytes ?? 0
    }
  }

  public func snapshot() -> TransferSnapshot {
    counters.withLock { stats in
      let now = ContinuousClock.now
      let rows = stats.active.values.sorted { $0.started < $1.started }
      return TransferSnapshot(
        sentBytes: stats.sent, receivedBytes: stats.received, completed: stats.completed, failed: stats.failed,
        cancelled: stats.cancelled, unconfirmed: stats.unconfirmed, retries: stats.retries,
        active: rows.map { $0.activity(state: .running, now: now) }, recent: stats.recent.reversed())
    }
  }
}
