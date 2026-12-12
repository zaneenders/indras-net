import Foundation
package import NIOCore
import Networking
import Synchronization

// Local services exchange one request and one response at a time. The socket owns the session.
package struct LocalSession: Sendable {
  private enum Failure: Codable {
    case blob(BlobStoreError)
    case other(String)
  }

  private let connection: Connection
  private let frames: AsyncThrowingStream<Frame, any Error>
  private let activity: Activity

  private final class Activity: Sendable {
    let last = Mutex(ContinuousClock.now)
  }

  package static func open<Input: Encodable & Sendable, Result: Sendable>(
    socket: String, service: String, request: Input,
    run: @escaping @Sendable (Self) async throws -> Result
  ) async throws -> Result {
    try NodePaths.validateSocket(socket)
    let payload = try JSONEncoder().encode(request)
    let connection = try await TCP.connect(unixDomainSocketPath: socket, connectTimeout: .seconds(2))
    return try await withConnection(connection) { session in
      try await session.write(encode(ControlRequest.session(service, payload), opcode: .request))
      return try await run(session)
    }
  }

  static func withConnection<Result: Sendable>(
    _ connection: Connection, run: @escaping @Sendable (Self) async throws -> Result
  ) async throws -> Result {
    let activity = Activity()
    return try await withTaskCancellationHandler {
      try await connection.executeThenClose { input, _ in
        let (frames, source) = AsyncThrowingStream<Frame, any Error>.makeStream(bufferingPolicy: .bufferingOldest(1))
        let session = Self(connection: connection, frames: frames, activity: activity)
        return try await withThrowingTaskGroup(of: Void.self) { tasks in
          tasks.addTask {
            do {
              for try await frame in input {
                guard case .enqueued = source.yield(frame) else {
                  throw IndraError("Unexpected pipelined local request")
                }
              }
              source.finish()
            } catch {
              source.finish(throwing: error)
            }
          }
          tasks.addTask {
            while !Task.isCancelled {
              let limit = activity.last.withLock { $0 } + NodeControl.commandTimeout
              guard ContinuousClock.now < limit else {
                source.finish(throwing: IndraError("Local connection timed out"))
                connection.channel.close(promise: nil)
                return
              }
              try await Task.sleep(until: limit)
            }
          }
          defer { tasks.cancelAll() }
          return try await run(session)
        }
      }
    } onCancel: {
      connection.channel.close(promise: nil)
    }
  }

  func write(_ frame: Frame) async throws {
    try Task.checkCancellation()
    try await connection.channel.writeAndFlush(frame).get()
    activity.last.withLock { $0 = .now }
  }

  func next() async throws -> Frame {
    var iterator = frames.makeAsyncIterator()
    guard let frame = try await iterator.next() else {
      try Task.checkCancellation()
      throw IndraError("Local peer disconnected")
    }
    activity.last.withLock { $0 = .now }
    if frame.opcode == ControlOpcode.sessionFailure.rawValue {
      switch try decode(frame, opcode: .sessionFailure, as: Failure.self) {
      case .blob(let error): throw error
      case .other(let message): throw IndraError(message)
      }
    }
    return frame
  }

  func fail(_ error: any Error) async throws {
    let failure = (error as? BlobStoreError).map(Failure.blob) ?? .other(String(describing: error))
    try await write(encode(failure, opcode: .sessionFailure))
  }

  package func send<T: Encodable & Sendable>(_ value: T) async throws {
    try await write(encode(value, opcode: .sessionValue))
  }

  package func receive<T: Decodable & Sendable>(_ type: T.Type) async throws -> T {
    try await decode(next(), opcode: .sessionValue, as: type)
  }

  package func sendBytes(_ bytes: ByteBuffer) async throws {
    try await write(Frame(target: controlTarget, opcode: ControlOpcode.sessionBytes.rawValue, payload: bytes))
  }

  package func receiveBytes() async throws -> ByteBuffer {
    let frame = try await next()
    guard frame.target == controlTarget, frame.opcode == ControlOpcode.sessionBytes.rawValue else {
      throw IndraError("Expected local binary data")
    }
    return frame.payload
  }
}
