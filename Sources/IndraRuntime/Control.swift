package import Foundation
import NIOCore
import Networking
import SetuCore
import SystemPackage
import TCPActorSystem
import _NIOFileSystem

#if canImport(Darwin)
import Darwin
#elseif canImport(Musl)
import Musl
#else
import Glibc
#endif

package enum ApplicationService {
  package static let connect = "indra.client.connect.v1"
  package static let store = "indra.client.store.v1"
  package static let worker = "indra.client.worker.v1"
  package static let blobs = "indra.client.blobs.v1"
}

package enum ControlRequest: Codable, Sendable {
  case status
  case monitor
  case services
  case queryService(String)
  case serviceCommand(String, Data)
  case session(String, Data)
  case ping(String)
  case join(PeerAddress)
  case retire(Set<UUID>)
  case reload

  var isApplicationRequest: Bool {
    switch self {
    case .serviceCommand(let name, _): name == ApplicationService.connect || name == ApplicationService.store
    case .session(let name, _): name == ApplicationService.worker || name == ApplicationService.blobs
    default: false
    }
  }
}

package enum ControlReply: Codable, Sendable {
  case status(NodeStatus)
  case monitor(MonitorSnapshot)
  case services([DiscoveredService])
  case pong(PingResult)
  case failure(String)
}

let controlTarget: UInt32 = 0x494E_4452

enum ControlOpcode: UInt32 {
  case request = 1
  case reply = 2
  case serviceReport = 3
  case serviceCommandReply = 4
  case sessionValue = 5
  case sessionBytes = 6
  case sessionFailure = 7
}

package enum NodeControl: Sendable {
  package static let commandTimeout: Duration = .seconds(65)

  package static func request(_ request: ControlRequest, socket: String, timeout: Duration) async throws -> ControlReply
  {
    try await exchange(request, socket: socket, timeout: timeout, decodeReply: decodeControlReply)
  }

  package static func query<Value: Codable & Sendable>(
    _ service: String, returning _: Value.Type, socket: String, timeout: Duration
  ) async throws -> [ServiceReport<Value>] {
    try await exchange(.queryService(service), socket: socket, timeout: timeout) { frame in
      if frame.opcode == ControlOpcode.reply.rawValue {
        _ = try decodeControlReply(frame)
        throw IndraError("Unexpected daemon response")
      }
      return try decode(frame, opcode: .serviceReport, as: [ServiceReport<Value>].self)
    }
  }

  package static func command<Input: Codable & Sendable, Output: Codable & Sendable>(
    _ name: String, input: Input, returning _: Output.Type, socket: String, timeout: Duration
  ) async throws -> Output {
    let payload = try JSONEncoder().encode(input)
    return try await exchange(.serviceCommand(name, payload), socket: socket, timeout: timeout) { frame in
      if frame.opcode == ControlOpcode.reply.rawValue {
        _ = try decodeControlReply(frame)
        throw IndraError("Unexpected daemon response")
      }
      return try decode(frame, opcode: .serviceCommandReply, as: Output.self)
    }
  }

  private static func exchange<Value: Sendable>(
    _ request: ControlRequest, socket: String, timeout: Duration,
    decodeReply: @escaping @Sendable (Frame) throws -> Value
  ) async throws -> Value {
    guard timeout > .zero else { throw IndraError("Control request timeout must be positive") }
    try NodePaths.validateSocket(socket)
    return try await withDeadline(
      deadline: .now.advanced(by: timeout), timeoutError: IndraError("Control request timed out")
    ) {
      let connection: Connection
      do {
        connection = try await TCP.connect(unixDomainSocketPath: socket, connectTimeout: .seconds(2))
      } catch {
        throw IndraError("Cannot connect to daemon at \(socket). Check its configured control socket. \(error)")
      }
      return try await withTaskCancellationHandler {
        try await connection.executeThenClose { input, output in
          try await output.write(encode(request, opcode: .request))
          output.finish()
          var iterator = input.makeAsyncIterator()
          guard let frame = try await iterator.next() else { throw IndraError("Daemon disconnected") }
          return try decodeReply(frame)
        }
      } onCancel: {
        connection.channel.close(promise: nil)
      }
    }
  }
}

package func serveNode(
  configuration source: NodeConfigurationFile, services: [ServiceInstaller], applicationSocket: String?,
  onReady: @Sendable (NodeIdentity) -> Void
) async throws {
  try await withExclusiveLease(at: source.path + ".daemon.lock", conflict: "Another daemon owns this configuration") {
    guard try await NodeConfiguration.load(path: source.path) == source.configuration else {
      throw IndraError("The configuration changed before startup. Load it again.")
    }
    try await StagingJournal(parent: FilePath(source.path).removingLastComponent()).recover()
    try await withSocketLease(at: source.configuration.controlSocket, applicationsOnly: false) {
      if let applicationSocket {
        try NodePaths.validateSocket(applicationSocket)
        try await withSocketLease(at: applicationSocket, applicationsOnly: true) {
          try await listen(
            configuration: source, services: services, applicationSocket: applicationSocket, onReady: onReady)
        }
      } else {
        try await listen(configuration: source, services: services, applicationSocket: nil, onReady: onReady)
      }
    }
  }
}

private func listen(
  configuration source: NodeConfigurationFile, services: [ServiceInstaller], applicationSocket: String?,
  onReady: @Sendable (NodeIdentity) -> Void
) async throws {
  let configuration = source.configuration
  let transportTimeout = NodeRuntime.transportTimeoutMilliseconds(configuration: configuration)
  let bulkRate = try ProcessInfo.processInfo.environment["INDRA_SETU_BYTES_PER_SECOND"].map { value in
    guard let bytes = Int64(value) else { throw IndraError("Invalid INDRA_SETU_BYTES_PER_SECOND") }
    return try TransferRate(bytesPerSecond: bytes)
  }
  let system = try await TCPActorSystem(
    host: configuration.listenHost, advertisedHost: configuration.advertisedHost, port: configuration.port,
    callTimeout: max(NodeControl.commandTimeout, .milliseconds(transportTimeout)),
    connectTimeout: .milliseconds(transportTimeout))
  if let bulkRate { await system.transfers.setBulkRate(bulkRate) }
  let runtime = NodeRuntime(
    configuration: configuration, configurationPath: source.path,
    peerHistoryPath: source.path + ".peers.json", system: system)
  do {
    try await runtime.start(services: services)
    try await withThrowingTaskGroup(of: Void.self) { tasks in
      defer { tasks.cancelAll() }
      let control = try await TCP.listen(unixDomainSocketPath: configuration.controlSocket)
      tasks.addTask { try await accept(control, runtime: runtime, applicationsOnly: false) }
      if let applicationSocket {
        let applications = try await TCP.listen(unixDomainSocketPath: applicationSocket)
        tasks.addTask { try await accept(applications, runtime: runtime, applicationsOnly: true) }
        // A private daemon umask can mask the named users in a directory's inherited ACL.
        try FileManager.default.setAttributes([.posixPermissions: 0o660], ofItemAtPath: applicationSocket)
      }
      onReady(await runtime.identity)
      tasks.addTask { try await runtime.runMembership() }
      _ = try await tasks.next()
    }
  } catch {
    await runtime.shutdown()
    throw error
  }
  await runtime.shutdown()
}

private func accept(_ listener: Listener, runtime: NodeRuntime, applicationsOnly: Bool) async throws {
  try await withTaskCancellationHandler {
    try await listener.executeThenClose { incoming in
      try await withThrowingDiscardingTaskGroup { clients in
        for try await connection in incoming {
          clients.addTask {
            try? await serveControlConnection(connection, runtime: runtime, applicationsOnly: applicationsOnly)
          }
        }
      }
    }
  } onCancel: {
    listener.channel.close(promise: nil)
  }
}

func serveControlConnection(_ connection: Connection, runtime: NodeRuntime, applicationsOnly: Bool) async throws {
  try await LocalSession.withConnection(connection) { session in
    let frame = try await session.next()
    do {
      let request = try decode(frame, opcode: .request, as: ControlRequest.self)
      guard !applicationsOnly || request.isApplicationRequest else {
        throw IndraError("This socket accepts application requests only")
      }
      if case .session(let name, let input) = request {
        do {
          try await runtime.receptionist.runSession(name, payload: input, session: session)
        } catch {
          try await session.fail(error)
        }
        return
      }
      let reply = try await withDeadline(
        deadline: .now + NodeControl.commandTimeout, timeoutError: IndraError("Control request timed out")
      ) { try await handle(request, runtime: runtime) }
      try await session.write(reply)
    } catch {
      try await session.write(encode(ControlReply.failure(String(describing: error)), opcode: .reply))
    }
  }
}

private func handle(_ request: ControlRequest, runtime: NodeRuntime) async throws -> Frame {
  let reply: ControlReply
  switch request {
  case .session: throw IndraError("Expected a single control request")
  case .status: reply = .status(await runtime.status())
  case .monitor: reply = .monitor(await runtime.monitor())
  case .services: reply = .services(await runtime.receptionist.services())
  case .queryService(let name):
    let status = await runtime.status()
    let payload = try await runtime.receptionist.query(name, status: status)
    return controlFrame(opcode: .serviceReport, payload: payload)
  case .serviceCommand(let name, let input):
    let payload = try await runtime.receptionist.command(name, payload: input)
    return controlFrame(opcode: .serviceCommandReply, payload: payload)
  case .ping(let target): reply = .pong(try await runtime.ping(target))
  case .join(let address): reply = .pong(try await runtime.join(address))
  case .retire(let ids):
    try await runtime.retire(ids)
    reply = .status(await runtime.status())
  case .reload:
    try await runtime.reload()
    reply = .status(await runtime.status())
  }
  return try encode(reply, opcode: .reply)
}

private func controlFrame(opcode: ControlOpcode, payload: Data) -> Frame {
  Frame(target: controlTarget, opcode: opcode.rawValue, payload: ByteBuffer(bytes: payload))
}

func encode<Value: Encodable>(_ value: Value, opcode: ControlOpcode) throws -> Frame {
  controlFrame(opcode: opcode, payload: try JSONEncoder().encode(value))
}

func decode<Value: Decodable>(_ frame: Frame, opcode: ControlOpcode, as type: Value.Type) throws -> Value {
  guard frame.target == controlTarget, frame.opcode == opcode.rawValue else {
    throw IndraError("Invalid control message")
  }
  return try JSONDecoder().decode(type, from: Data(frame.payload.readableBytesView))
}

private func decodeControlReply(_ frame: Frame) throws -> ControlReply {
  let reply = try decode(frame, opcode: .reply, as: ControlReply.self)
  if case .failure(let message) = reply { throw IndraError(message) }
  return reply
}

func withDeadline<Value: Sendable>(
  deadline: ContinuousClock.Instant, timeoutError: any Error, operation: @escaping @Sendable () async throws -> Value
) async throws -> Value {
  try await withThrowingTaskGroup(of: Value.self) { tasks in
    tasks.addTask { try await operation() }
    tasks.addTask {
      try await Task.sleep(until: deadline, clock: .continuous)
      throw timeoutError
    }
    defer { tasks.cancelAll() }
    guard let value = try await tasks.next() else { throw CancellationError() }
    return value
  }
}

private func withSocketLease(at socket: String, applicationsOnly: Bool, execute: @Sendable () async throws -> Void)
  async throws
{
  let fileSystem = FileSystem.shared
  let path = FilePath(socket)
  let parent = path.removingLastComponent()
  try await createPrivateDirectory(at: parent)
  guard let info = try await fileSystem.info(forFileAt: parent, infoAboutSymbolicLink: true),
    info.type == .directory, info.permissions.rawValue & (applicationsOnly ? 0o067 : 0o077) == 0,
    info.userID.rawValue == geteuid()
  else { throw IndraError("Control socket directory must belong to this user and have mode 0700") }

  try await withExclusiveLease(at: socket + ".lock", conflict: "Another daemon owns this control socket") {
    if let existing = try await fileSystem.info(forFileAt: path, infoAboutSymbolicLink: true) {
      guard existing.type == .socket else { throw IndraError("Control path exists and is not a socket") }
      try await fileSystem.removeItem(at: path, strategy: .sequential, recursively: false)
    }
    defer {
      await withTaskCancellationShield {
        if let info = try? await fileSystem.info(forFileAt: path, infoAboutSymbolicLink: true), info.type == .socket {
          _ = try? await fileSystem.removeItem(at: path, strategy: .sequential, recursively: false)
        }
      }
    }
    try await execute()
  }
}

private func withExclusiveLease(at path: String, conflict: String, execute: @Sendable () async throws -> Void)
  async throws
{
  try await FileSystem.shared.withFileHandle(
    forReadingAndWritingAt: FilePath(path),
    options: .init(
      existingFile: .open, newFile: .init(permissions: .ownerReadWrite, transactionalCreation: false),
      followSymbolicLinks: false, closeOnExec: true)
  ) { lease in
    try await lease.withUnsafeDescriptor { descriptor in
      while flock(descriptor.rawValue, LOCK_EX | LOCK_NB) != 0 {
        let error = Errno(rawValue: errno)
        if error == .wouldBlock { throw IndraError(conflict) }
        if error != .interrupted { throw error }
      }
    }
    try await execute()
  }
}
