package import Foundation
import NIOCore
import Networking
package import SetuCore

package struct TransferTicket: Codable, Sendable {
  package let id: UUID
  package let endpoint: ActorEndpoint
  package let byteCount: Int64
  package let kind: TransferKind
}

package enum PullStatus: Codable, Sendable {
  case running(bytes: Int64)
  case complete(TransferReceipt)
}

package actor DataTransfers {
  private struct Offer {
    let ticket: TransferTicket
    let peer: ActorEndpoint
    let expiration: Task<Void, Never>
    let expires: ContinuousClock.Instant
    let open: @Sendable () async throws -> TransferBody
  }

  private struct OutboundTransfer {
    let dial: Task<Connection, any Error>
    let task: Task<TransferReceipt, any Error>
  }

  package nonisolated let monitor = TransferMonitor()
  private(set) var bulkRate: TransferRate?
  package func setBulkRate(_ rate: TransferRate) { bulkRate = rate }

  nonisolated let endpoint: ActorEndpoint
  private let connectTimeout: TimeAmount
  private var offers: [UUID: Offer] = [:]
  private var outbound: [UUID: OutboundTransfer] = [:]
  private var pulls: [UUID: Task<Void, Never>] = [:]
  private var serving: Set<UUID> = []
  private var receipts: [TransferReceipt] = []
  private var closingTask: Task<Void, Never>?
  private var stopped: Bool { closingTask != nil }

  init(endpoint: ActorEndpoint, connectTimeout: TimeAmount) {
    self.endpoint = endpoint
    self.connectTimeout = connectTimeout
  }

  /// A service authorizes a peer over RPC. Open storage only when that peer claims the ticket.
  package func offer(
    to peer: ActorEndpoint, byteCount: Int64, kind: TransferKind,
    open: @escaping @Sendable () async throws -> TransferBody
  ) throws -> TransferTicket {
    guard !stopped else { throw RPCError.shutDown }
    guard byteCount >= 0, offers.count + serving.count < 128 else { throw TransferError("Transfer offer refused") }
    let ticket = TransferTicket(id: UUID(), endpoint: endpoint, byteCount: byteCount, kind: kind)
    let expires = ContinuousClock.now + .seconds(60)
    let expiration = Task { [weak self] in
      do { try await Task.sleep(until: expires, clock: .continuous) } catch { return }
      await self?.withdraw(ticket.id)
    }
    offers[ticket.id] = Offer(ticket: ticket, peer: peer, expiration: expiration, expires: expires, open: open)
    return ticket
  }

  package func withdraw(_ id: UUID) { offers.removeValue(forKey: id)?.expiration.cancel() }

  func claim(_ id: UUID, peer: ActorEndpoint) throws -> (TransferTicket, @Sendable () async throws -> TransferBody) {
    guard !stopped, let offer = offers[id], offer.expires > .now, offer.peer == peer else {
      throw TransferError("Unknown or expired transfer ticket")
    }
    offer.expiration.cancel()
    offers.removeValue(forKey: id)
    serving.insert(id)
    return (offer.ticket, offer.open)
  }

  func release(_ id: UUID) { serving.remove(id) }

  func commit(_ sink: any DataSink, receipt: TransferReceipt) async throws {
    try Task.checkCancellation()
    guard !stopped else { throw RPCError.shutDown }
    // The connection owner must remain cancellable while publication finishes.
    let publication = Task { try await sink.commit(receipt: receipt) }
    do { try await publication.value } catch is UnconfirmedPublication { throw CommitUnconfirmed(expected: receipt) }
    if receipts.count == 1024 { receipts.removeFirst() }
    receipts.append(receipt)
  }

  package func receipt(for id: UUID) -> TransferReceipt? { receipts.last { $0.id == id } }

  // A peer-to-peer copy may outlive the initiating control RPC. No task is retained
  // after completion. Polling then uses the same bounded, post-publication receipt log.
  package func startPull(
    _ ticket: TransferTicket, sink: @escaping @Sendable () async throws -> any DataSink
  ) throws {
    guard !stopped else { throw RPCError.shutDown }
    guard pulls.count < 8, pulls[ticket.id] == nil else { throw RPCError.overloaded }
    pulls[ticket.id] = Task {
      defer { pulls[ticket.id] = nil }
      _ = try? await transfer(ticket, resume: nil) { .sink(try await sink()) }
    }
  }

  package func pollPull(_ id: UUID) throws -> PullStatus {
    // Publication can finish before the connection drains its acknowledgement.
    if let receipt = receipt(for: id) { return .complete(receipt) }
    if pulls[id] != nil { return .running(bytes: monitor.receivedBytes(for: id)) }
    throw TransferError("Failed or expired transfer")
  }

  package func cancelPull(_ id: UUID) { pulls[id]?.cancel() }

  // Keep the unpublished sink and incremental digest only within this call.
  // Each retry needs a fresh, single-use grant for the same peer and content.
  package func download(
    _ initial: TransferTicket, sink: any DataSink,
    refresh: @Sendable () async throws -> TransferTicket
  ) async throws -> TransferReceipt {
    var published = false
    defer {
      if !published { await withTaskCancellationShield { await sink.abort() } }
    }
    var ticket = initial
    var stream = try TransferStream(byteCount: initial.byteCount)
    let maximumAttempts = 3
    for attempt in 0..<maximumAttempts {
      do {
        let result = try await transfer(ticket, resume: stream) { .sink(sink) }
        published = true
        return result
      } catch let error as CommitUnconfirmed {
        published = true
        throw error
      } catch let paused as InterruptedDownload {
        try Task.checkCancellation()
        guard attempt + 1 < maximumAttempts else { throw RPCError.disconnected }
        try await Task.sleep(for: .milliseconds(100 << attempt))
        ticket = try await refresh()
        guard ticket.endpoint == initial.endpoint, ticket.byteCount == initial.byteCount, ticket.kind == initial.kind
        else { throw RPCError.invalidMessage }
        stream = paused.stream
        monitor.recordRetry()
      }
    }
    preconditionFailure()
  }

  package func transfer(
    _ ticket: TransferTicket, resume: TransferStream?, open: @escaping @Sendable () async throws -> TransferBody
  ) async throws -> TransferReceipt {
    try Task.checkCancellation()
    guard !stopped else { throw RPCError.shutDown }
    guard ticket.byteCount >= 0, outbound.count < 128, outbound[ticket.id] == nil else {
      throw TransferError("Cannot start transfer")
    }
    let dial = Task { [connectTimeout] in
      try await FramedTCP<ActorFraming>.connect(
        host: ticket.endpoint.host, port: ticket.endpoint.port, connectTimeout: connectTimeout)
    }
    let task = Task {
      let connection = try await dial.value
      guard !stopped, let owner = outbound[ticket.id]?.task else {
        try? await connection.channel.close(mode: .all, file: #fileID, line: #line)
        throw RPCError.shutDown
      }
      return try await withTaskCancellationHandler {
        try await DataWire.connect(
          ticket, connection: connection, transfers: self, resume: resume, open: open, cancel: owner.cancel)
      } onCancel: {
        connection.channel.close(promise: nil)
      }
    }
    outbound[ticket.id] = OutboundTransfer(dial: dial, task: task)
    defer { outbound.removeValue(forKey: ticket.id) }
    return try await withTaskCancellationHandler {
      try await task.value
    } onCancel: {
      dial.cancel()
      task.cancel()
    }
  }

  func close() async {
    if let closingTask {
      await closingTask.value
      return
    }
    let active = Array(outbound.values)
    let pending = Array(pulls.values)
    for pull in pending { pull.cancel() }
    for offer in offers.values { offer.expiration.cancel() }
    offers.removeAll()
    for transfer in active {
      transfer.dial.cancel()
      transfer.task.cancel()
    }
    let task = Task {
      await withTaskGroup(of: Void.self) { tasks in
        for transfer in active {
          let dial = transfer.dial
          tasks.addTask {
            guard let connection = try? await dial.value else { return }
            connection.channel.close(mode: .all, promise: nil)
            try? await connection.channel.closeFuture.get()
          }
        }
      }
    }
    closingTask = task
    await task.value
  }

  func shutdown() async {
    await close()
    for pull in pulls.values { await pull.value }
    for transfer in outbound.values { _ = await transfer.task.result }
  }
}
