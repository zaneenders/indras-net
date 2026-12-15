import Foundation
import IndraClient
import IndraNode
import IndraRaft
import IndraRuntime
import NIOCore
import Synchronization
import Testing
import _NIOFileSystem

@Suite(.timeLimit(.minutes(1)))
struct SocketClientTests {
  private enum FileJob: JobDefinition {
    typealias Input = BlobRef
    typealias Output = BlobRef
    typealias Stage = NoJobStage
    static let name = "file-job"
    static let version: UInt32 = 1
    static let attemptPolicy = JobAttemptPolicy<Stage>.fixedTimeout(.seconds(20))
  }

  @Test func fileJobsUseVerifiedBlobsAndCleanUpAfterRetry() async throws {
    try await withDaemon { socket, root, _ in
      try await IndraClient.withConnection(socket: socket) { client in
        let input = root.appending("source")
        let bytes = [UInt8](repeating: 42, count: 1_200_000)
        try await bytes.write(
          toFileAt: input, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
        let ref = try await client.blobs.put(fileAt: input.string, copies: 1)
        #expect(try await client.blobs.repair(sha256: ref.sha256) == ref)
        let attempts = Mutex<[FilePath]>([])
        try await client.jobs.registerFileJob(
          FileJob.self, queue: "files", maxConcurrent: 1, blobs: client.blobs, outputCopies: 1,
          scratchDirectory: root.string
        ) { source, output, context in
          attempts.withLock { $0.append(FilePath(source).removingLastComponent()) }
          #expect(try await [UInt8](contentsOf: FilePath(source), maximumSizeAllowed: .bytes(1_200_000)) == bytes)
          try await [UInt8(7)].write(
            toFileAt: FilePath(output), absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
          if context.attempt == 1 { throw JobFailure.retryable(code: "interrupted") }
        }
        let id = JobID<FileJob>(UUID())
        var batch = StateBatch()
        batch.enqueue(
          try JobSubmission(
            id, input: ref,
            options: JobOptions(
              queue: "files", notBefore: .now, maximumAttempts: 2, initialRetryDelay: .zero, maximumRetryDelay: .zero)))
        try await client.state.commit(batch, requestID: UUID())
        let deadline = ContinuousClock.now + .seconds(20)
        while ContinuousClock.now < deadline {
          if case .succeeded(let result, let count) = try await client.jobs.status(id) {
            #expect(count == 2)
            let output = root.appending("result")
            try await client.blobs.get(result, to: output.string)
            #expect(try await [UInt8](contentsOf: output, maximumSizeAllowed: .bytes(1)) == [7])
            let directories = attempts.withLock { $0 }
            #expect(Set(directories).count == 2)
            for path in directories {
              #expect(try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true) == nil)
            }
            return
          }
          try await Task.sleep(for: .milliseconds(100))
        }
        Issue.record("File job did not complete")
      }
    }
  }

  private enum DoubleNumber: JobDefinition {
    typealias Input = Int
    typealias Output = Int
    typealias Stage = NoJobStage
    static let name = "double"
    static let version: UInt32 = 1
    static let attemptPolicy = JobAttemptPolicy<Stage>.fixedTimeout(.seconds(20))
  }

  private func withDaemon(_ test: @Sendable (String, FilePath, Task<Void, Never>) async throws -> Void) async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let raft = root.appending("raft")
      try await FileSystem.shared.createDirectory(
        at: raft, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      let socket = root.appending("run/indra.sock").string
      let config = NodeConfiguration(
        id: UUID(), name: "only-node", cluster: "socket-test", storeID: UUID(),
        services: .init(
          replicaHosting: .replica(directory: raft.string, startup: .bootstrap),
          blobDirectory: root.appending("blobs").string, setuDirectory: nil),
        controlSocket: socket, listenHost: "127.0.0.1", advertisedHost: "127.0.0.1",
        port: 0, seeds: [], probeIntervalMilliseconds: 200, requestTimeoutMilliseconds: 500)
      let file = try await config.create(path: root.appending("node.json").string)
      let daemon = try await start(file)
      defer {
        daemon.cancel()
        await daemon.value
      }
      try await test(socket, root, daemon)
    }
  }

  private func start(_ file: NodeConfigurationFile) async throws -> Task<Void, Never> {
    let (events, ready) = AsyncThrowingStream<Void, any Error>.makeStream(bufferingPolicy: .bufferingOldest(1))
    let daemon = Task {
      do {
        try await runNode(configuration: file, services: []) { _ in
          ready.yield(())
          ready.finish()
        }
      } catch { ready.finish(throwing: error) }
    }
    do {
      var iterator = events.makeAsyncIterator()
      _ = try #require(try await iterator.next())
      return daemon
    } catch {
      daemon.cancel()
      await daemon.value
      throw error
    }
  }

  @Test func applicationSocketAllowsJobsAndStateButRefusesDaemonControl() async throws {
    try await withDaemon { control, root, daemon in
      daemon.cancel()
      await daemon.value
      let file = try await NodeConfigurationFile(loading: root.appending("node.json").string)
      let socket = root.appending("apps/access.sock").string
      let (events, ready) = AsyncThrowingStream<Void, any Error>.makeStream(bufferingPolicy: .bufferingOldest(1))
      try await withThrowingTaskGroup(of: Void.self) { tasks in
        tasks.addTask {
          do {
            try await serveNode(configuration: file, services: [StoreService.install], applicationSocket: socket) { _ in
              ready.yield(())
              ready.finish()
            }
          } catch {
            ready.finish(throwing: error)
            if !Task.isCancelled { throw error }
          }
        }
        defer { tasks.cancelAll() }
        var iterator = events.makeAsyncIterator()
        _ = try #require(try await iterator.next())
        let info = try await FileSystem.shared.info(forFileAt: FilePath(socket), infoAboutSymbolicLink: true)
        #expect(info?.permissions.rawValue == 0o660)
        try await IndraClient.withConnection(socket: socket) { client in
          try await client.jobs.register(DoubleNumber.self, queue: "local", maxConcurrent: 1) { input, _ in input * 2 }
          var batch = StateBatch()
          batch.put("key", value: .string("shared"))
          try await client.state.commit(batch, requestID: UUID())
          let value = try await client.state.value(for: "key")
          #expect(value == .string("shared"))
        }
        for request: ControlRequest in [.status, .reload, .retire([UUID()]), .serviceCommand("indra.raft.v1", Data())] {
          let error = try await #require(throws: IndraError.self) {
            try await NodeControl.request(request, socket: socket, timeout: .seconds(2))
          }
          #expect(error.description == "This socket accepts application requests only")
        }
        _ = try await NodeControl.request(.status, socket: control, timeout: .seconds(2))
      }
    }
  }

  @Test func existingClientsRejectADifferentStoreAtTheSameSocket() async throws {
    try await withDaemon { socket, root, daemon in
      let original = try await IndraClient.connect(socket: socket)
      defer { await original.shutdown() }
      daemon.cancel()
      await daemon.value
      let raft = root.appending("second-raft")
      try await FileSystem.shared.createDirectory(
        at: raft, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      var config = try await NodeConfigurationFile(loading: root.appending("node.json").string).configuration
      config.storeID = UUID()
      config.services.replicaHosting = .replica(directory: raft.string, startup: .bootstrap)
      config.services.blobDirectory = root.appending("second-blobs").string
      let replacement = try await start(config.create(path: root.appending("second.json").string))
      defer {
        replacement.cancel()
        await replacement.value
      }
      let current = try await IndraClient.connect(socket: socket)
      defer { await current.shutdown() }
      #expect(current.storeID != original.storeID)
      var batch = StateBatch()
      batch.put("key", value: .string("old"))
      await #expect(throws: IndraError.self) { try await original.state.commit(batch, requestID: UUID()) }
      #expect(try await current.state.value(for: "key") == nil)
      let content = try BlobRef(sha256: String(repeating: "a", count: 64), byteCount: 10)
      await #expect(throws: BlobStoreError.unavailable) {
        _ = try await original.ownedBlobs.reference(on: original.bootstrapNode, allocation: UUID(), content: content)
      }
      await current.shutdown()
      await #expect(throws: (any Error).self) { _ = try await current.state.value(for: "key") }
      await #expect(throws: (any Error).self) {
        _ = try await current.ownedBlobs.reference(on: current.bootstrapNode, allocation: UUID(), content: content)
      }
    }
  }

  @Test func losingTheOnlyWorkerLeavesReplicatedBlobsReadableAndJobsQueuedUntilRecovery() async throws {
    try await withDaemon { socket, root, _ in
      guard case .status(let status) = try await NodeControl.request(.status, socket: socket, timeout: .seconds(2))
      else { throw IndraError("Missing store identity") }
      var config = try await NodeConfiguration.load(path: root.appending("node.json").string)
      config.id = UUID()
      config.name = "worker-host"
      config.controlSocket = root.appending("run/worker.sock").string
      config.seeds = [status.node.address]
      config.services = .init(
        replicaHosting: .client(bootstrapNode: status.node.id),
        blobDirectory: root.appending("worker-blobs").string, setuDirectory: nil)
      let file = try await config.create(path: root.appending("worker.json").string)
      let daemon = try await start(file)
      defer {
        daemon.cancel()
        await daemon.value
      }
      let producer = try await IndraClient.connect(socket: socket)
      defer { await producer.shutdown() }
      let worker = try await IndraClient.connect(socket: config.controlSocket)
      defer { await worker.shutdown() }
      try await worker.jobs.register(DoubleNumber.self, queue: "media", maxConcurrent: 1) { value, _ in value * 2 }
      let input = root.appending("source")
      let bytes = Array("replicated media".utf8)
      try await bytes.write(
        toFileAt: input, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      let blob: BlobRef
      let deadline = ContinuousClock.now + .seconds(15)
      while true {
        do {
          blob = try await producer.blobs.put(fileAt: input.string, copies: 2)
          break
        } catch BlobStoreError.insufficientCopies where ContinuousClock.now < deadline {
          try await Task.sleep(for: .milliseconds(100))
        }
      }
      daemon.cancel()
      await daemon.value
      let job = JobID<DoubleNumber>(UUID())
      var batch = StateBatch()
      batch.put("workspace", value: .string("updated"))
      batch.enqueue(
        try JobSubmission(
          job, input: 21,
          options: JobOptions(
            queue: "media", notBefore: .now, maximumAttempts: 2, initialRetryDelay: .zero, maximumRetryDelay: .zero)))
      try await producer.state.commit(batch, requestID: UUID())
      #expect(try await producer.state.value(for: "workspace") == .string("updated"))
      let output = root.appending("surviving-copy")
      try await producer.blobs.get(blob, to: output.string)
      #expect(try Data(contentsOf: URL(filePath: output.string)) == Data(bytes))
      guard case .queued(_, 0) = try await producer.jobs.status(job) else {
        throw IndraError("Expected queued work while the worker host was offline")
      }
      let restored = try await start(file)
      defer {
        restored.cancel()
        await restored.value
      }
      let recovery = ContinuousClock.now + .seconds(20)
      while ContinuousClock.now < recovery {
        if case .succeeded(42, _) = try await producer.jobs.status(job) { return }
        try await Task.sleep(for: .milliseconds(100))
      }
      Issue.record("The returning worker did not finish the queued job")
    }
  }

  @Test func workerReattachesToTheSameDaemonAfterRestart() async throws {
    try await withDaemon { socket, root, daemon in
      let worker = try await IndraClient.connect(socket: socket)
      defer { await worker.shutdown() }
      try await worker.jobs.register(DoubleNumber.self, queue: "local", maxConcurrent: 1) { input, _ in input * 2 }
      daemon.cancel()
      await daemon.value
      let replacement = try await start(NodeConfigurationFile(loading: root.appending("node.json").string))
      defer {
        replacement.cancel()
        await replacement.value
      }
      for _ in 0..<120 {
        if case .services(let services) = try await NodeControl.request(.services, socket: socket, timeout: .seconds(2)),
          services.contains(where: { $0.registration.key == "indra.jobs.worker.local.double.v1" })
        {
          let id = JobID<DoubleNumber>(UUID())
          var batch = StateBatch()
          batch.enqueue(
            try JobSubmission(
              id, input: 7,
              options: JobOptions(
                queue: "local", notBefore: .now, maximumAttempts: 2, initialRetryDelay: .zero, maximumRetryDelay: .zero)
            ))
          try await worker.state.commit(batch, requestID: UUID())
          for _ in 0..<50 {
            if case .succeeded(14, _) = try await worker.jobs.status(id) { return }
            try await Task.sleep(for: .milliseconds(100))
          }
          Issue.record("Reconnected worker did not process queued work")
          return
        }
        try await Task.sleep(for: .milliseconds(100))
      }
      Issue.record("Worker did not re-register")
    }
  }

  @Test func clientsShareStateAndExecuteDurableJobsWithoutJoiningSWIM() async throws {
    try await withDaemon { socket, _, _ in
      let producer = try await IndraClient.connect(socket: socket)
      defer { await producer.shutdown() }
      let id = JobID<DoubleNumber>(UUID())
      var batch = StateBatch()
      batch.require("key", equals: nil)
      batch.put("key", value: .string("value"))
      batch.enqueue(
        try JobSubmission(
          id, input: 21,
          options: JobOptions(
            queue: "local", notBefore: .now, maximumAttempts: 2, initialRetryDelay: .zero, maximumRetryDelay: .zero)))
      let request = UUID()
      try await producer.state.commit(batch, requestID: request)
      try await producer.state.commit(batch, requestID: request)
      var different = StateBatch()
      different.put("other", value: .string("changed"))
      await #expect(throws: StateWriteError.requestConflict) {
        try await producer.state.commit(different, requestID: request)
      }
      await #expect(throws: StateWriteError.conditionFailed) {
        try await producer.state.commit(batch, requestID: UUID())
      }
      await #expect(throws: StateReadError.invalidLimit) {
        _ = try await producer.state.scan(in: "a"..<"z", after: nil, limit: 0)
      }
      try await IndraClient.withConnection(socket: socket) { worker in
        #expect(try await worker.state.value(for: "key") == .string("value"))
        try await worker.jobs.register(DoubleNumber.self, queue: "local", maxConcurrent: 1) { input, _ in input * 2 }
        guard case .status(let status) = try await NodeControl.request(.status, socket: socket, timeout: .seconds(2)),
          case .services(let services) = try await NodeControl.request(.services, socket: socket, timeout: .seconds(2))
        else { throw IndraError("Missing daemon status") }
        #expect(status.members.isEmpty)
        #expect(
          services.contains { $0.node == status.node && $0.registration.key == "indra.jobs.worker.local.double.v1" })
        for _ in 0..<100 {
          if case .succeeded(let value, _) = try await producer.jobs.status(id) {
            #expect(value == 42)
            return
          }
          try await Task.sleep(for: .milliseconds(50))
        }
        Issue.record("Worker did not complete the job")
      }
      for _ in 0..<50 {
        if case .services(let services) = try await NodeControl.request(.services, socket: socket, timeout: .seconds(2)),
          !services.contains(where: { $0.registration.key.contains("indra.jobs.worker") })
        {
          return
        }
        try await Task.sleep(for: .milliseconds(20))
      }
      Issue.record("Worker registration outlived the socket")
    }
  }

  @Test(arguments: [false, true])
  func blobsStreamBetweenSeparateClientsAndPreserveReleaseErrors(forwarding: Bool) async throws {
    try await withDaemon { replica, root, _ in
      let socket: String
      let forwarder: Task<Void, Never>?
      if forwarding {
        guard case .status(let status) = try await NodeControl.request(.status, socket: replica, timeout: .seconds(2))
        else { throw IndraError("Missing replica status") }
        socket = root.appending("run/forwarder.sock").string
        var config = try await NodeConfigurationFile(loading: root.appending("node.json").string).configuration
        config.id = UUID()
        config.name = "forwarder"
        config.controlSocket = socket
        config.seeds = [status.node.address]
        config.services = .init(
          replicaHosting: .client(bootstrapNode: status.node.id), blobDirectory: nil, setuDirectory: nil)
        forwarder = try await start(config.create(path: root.appending("forwarder.json").string))
      } else {
        socket = replica
        forwarder = nil
      }
      defer {
        forwarder?.cancel()
        await forwarder?.value
      }
      let sender = try await IndraClient.connect(socket: socket)
      defer { await sender.shutdown() }
      let receiver = try await IndraClient.connect(socket: socket)
      defer { await receiver.shutdown() }
      var batch = StateBatch()
      batch.put("ready", value: .string("yes"))
      try await sender.state.commit(batch, requestID: UUID())
      try await IndraClient.withConnection(socket: replica) { client in
        let value = try await client.state.value(for: "ready")
        #expect(value == .string("yes"))
        #expect(client.bootstrapNode == sender.bootstrapNode)
      }
      let data = [UInt8](repeating: 17, count: 600_013)
      let file = root.appending("source")
      try await data.write(
        toFileAt: file, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      let blob = try await sender.blobs.put(fileAt: file.string, copies: 1)
      let output = root.appending("output")
      try await receiver.blobs.get(blob, to: output.string)
      #expect(try Data(contentsOf: URL(filePath: output.string)) == Data(data))
      let ref = try await sender.ownedBlobs.reference(on: sender.bootstrapNode, allocation: UUID(), content: blob)
      try await sender.ownedBlobs.put(
        ref, from: .read { offset, max in ByteBuffer(bytes: data.dropFirst(Int(offset)).prefix(max)) },
        progress: { _ in })
      let owned = root.appending("owned")
      try await receiver.ownedBlobs.get(ref, to: owned.string, progress: { _ in })
      #expect(try Data(contentsOf: URL(filePath: owned.string)) == Data(data))
      try await sender.ownedBlobs.release(ref)
      await #expect(throws: BlobStoreError.released) {
        try await receiver.ownedBlobs.get(ref, to: root.appending("gone").string, progress: { _ in })
      }
    }
  }
}
