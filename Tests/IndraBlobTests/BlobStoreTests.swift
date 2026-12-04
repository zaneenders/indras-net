import Foundation
import IndraNode
import Synchronization
import Testing
import _NIOFileSystem

@Suite(.timeLimit(.minutes(1)))
struct BlobStoreTests {
  @Test func invalidReferencesAreRejectedByTheInitializerAndDecoder() throws {
    let digest = String(repeating: "a", count: 64)
    let malformed: [(String, Int64)] = [
      ("../blob", 1), (String(digest.dropLast()), 0), (digest.uppercased(), 0),
      ("g" + digest.dropFirst(), 0), (digest, -1)
    ]
    for (sha256, count) in malformed {
      #expect(throws: BlobStoreError.invalidReference) { try BlobRef(sha256: sha256, byteCount: count) }
      let json = #"{"sha256":"\#(sha256)","byteCount":\#(count)}"#
      #expect(throws: BlobStoreError.invalidReference) { try JSONDecoder().decode(BlobRef.self, from: Data(json.utf8)) }
    }
  }

  @Test func replicatedUploadSurvivesPeerLossAndRestart() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let storeID = UUID()
      let reader = try await BlobNode.start(
        name: "reader", id: storeID, storeID: storeID, seeds: [], storage: nil, root: root)
      defer { await reader.stop() }
      let firstID = UUID()
      let firstStorage = root.appending("first-blobs")
      let first = try await BlobNode.start(
        name: "first", id: firstID, storeID: storeID, seeds: [reader.address], storage: firstStorage, root: root)
      defer { await first.stop() }
      await #expect(throws: IndraError.self) {
        let duplicate = try await BlobNode.start(
          name: "duplicate", id: UUID(), storeID: storeID, seeds: [reader.address], storage: firstStorage, root: root)
        await duplicate.stop()
      }
      let second = try await BlobNode.start(
        name: "second", id: UUID(), storeID: storeID, seeds: [reader.address], storage: root.appending("second-blobs"),
        root: root)
      defer { await second.stop() }
      let otherID = UUID()
      let other = try await BlobNode.start(
        name: "other", id: otherID, storeID: UUID(), seeds: [reader.address], storage: root.appending("other-blobs"),
        root: root)
      defer { await other.stop() }

      let source = root.appending("source")
      let bytes = [UInt8](repeating: 0x41, count: 1_200_000) + [0, 0xff]
      try await bytes.write(
        toFileAt: source, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      let blobs = try await reader.context.blobs
      // Wait for membership and service registration to reach the reader.
      let deadline = ContinuousClock.now + .seconds(15)
      let ref: BlobRef
      while true {
        do {
          ref = try await blobs.put(fileAt: source.string, copies: 2)
          break
        } catch BlobStoreError.insufficientCopies where ContinuousClock.now < deadline {
          try await Task.sleep(for: .milliseconds(50))
        }
      }
      #expect(ref.byteCount == 1_200_002)
      #expect(ref.sha256 == "062dd0c05d46cdbba6cca4e5291fe9456d72b6685b6fadab51b8b3a3d9c19214")
      #expect(try await blobs.put(fileAt: source.string, copies: 2) == ref)
      // The third host must be discoverable before asserting it cannot count toward this store's copies.
      while await !reader.context.receptionist.services().contains(where: {
        $0.node.id == otherID && $0.registration.key.hasPrefix("indra.blobs.")
      }) {
        guard ContinuousClock.now < deadline else { throw IndraError("Other store's blob host was not discovered") }
        try await Task.sleep(for: .milliseconds(50))
      }
      await #expect(throws: BlobStoreError.insufficientCopies) {
        try await blobs.put(fileAt: source.string, copies: 3)
      }
      let saved = try JSONEncoder().encode(ref)
      _ = try await FileSystem.shared.removeItem(at: source, strategy: .sequential, recursively: false)
      await first.stop()
      let survivingCopy = root.appending("surviving-copy")
      try await blobs.get(ref, to: survivingCopy.string)
      let received = try await [UInt8](contentsOf: survivingCopy, maximumSizeAllowed: .bytes(1_200_002))
      #expect(received.elementsEqual(bytes))

      await second.stop()
      let restarted = try await BlobNode.start(
        name: "first", id: firstID, storeID: storeID, seeds: [reader.address], storage: firstStorage, root: root)
      defer { await restarted.stop() }
      let restored = try JSONDecoder().decode(BlobRef.self, from: saved)
      let restartedCopy = root.appending("restarted-copy")
      try await restarted.context.blobs.get(restored, to: restartedCopy.string)
      let persisted = try await [UInt8](contentsOf: restartedCopy, maximumSizeAllowed: .bytes(1_200_002))
      #expect(persisted.elementsEqual(bytes))
    }
  }

  @Test func concurrentEmptyUploadsAndCreateOnlyDownloads() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let id = UUID()
      let host = try await BlobNode.start(
        name: "host", id: id, storeID: id, seeds: [], storage: root.appending("blobs"), root: root)
      defer { await host.stop() }
      let blobs = try await host.context.blobs
      let source = root.appending("empty")
      try await [UInt8]().write(
        toFileAt: source, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      async let concurrent = blobs.put(fileAt: source.string, copies: 1)
      let ref = try await blobs.put(fileAt: source.string, copies: 1)
      let duplicate = try await concurrent
      #expect(duplicate == ref)
      #expect(ref.byteCount == 0)
      #expect(ref.sha256 == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
      let destination = root.appending("download")
      try await blobs.get(ref, to: destination.string)
      #expect(try await FileSystem.shared.info(forFileAt: destination)?.size == 0)
      try await Array("keep".utf8).write(
        toFileAt: destination, absoluteOffset: 0, options: .modifyFile(createIfNecessary: false, permissions: nil))
      await #expect(throws: IndraError.self) { try await blobs.get(ref, to: destination.string) }
      #expect(try await String(contentsOf: destination, maximumSizeAllowed: .bytes(4)) == "keep")
    }
  }

  @Test func corruptStoredBytesNeverPublishADownload() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let id = UUID()
      let storage = root.appending("blobs")
      let host = try await BlobNode.start(name: "host", id: id, storeID: id, seeds: [], storage: storage, root: root)
      defer { await host.stop() }
      let blobs = try await host.context.blobs
      let source = root.appending("source")
      try await Array("abc".utf8).write(
        toFileAt: source, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      let ref = try await blobs.put(fileAt: source.string, copies: 1)
      try await [UInt8(0)].write(
        toFileAt: storage.appending(ref.sha256), absoluteOffset: 1,
        options: .modifyFile(createIfNecessary: false, permissions: nil))
      let destination = root.appending("download")
      await #expect(throws: BlobStoreError.integrityMismatch) { try await blobs.get(ref, to: destination.string) }
      #expect(try await FileSystem.shared.info(forFileAt: destination, infoAboutSymbolicLink: true) == nil)
      #expect(try await blobs.put(fileAt: source.string, copies: 1) == ref)
      try await blobs.get(ref, to: destination.string)
      #expect(try await String(contentsOf: destination, maximumSizeAllowed: .bytes(3)) == "abc")
    }
  }
}

private struct BlobNode {
  let address: PeerAddress
  let context: ServiceContext
  let task: Task<Void, Never>

  static func start(
    name: String, id: UUID, storeID: UUID, seeds: [PeerAddress], storage: FilePath?, root: FilePath
  ) async throws -> Self {
    let config = root.appending("\(name).json").string
    let socket = root.appending("run/\(name).sock").string
    let hosting: ReplicaHosting
    if id == storeID {
      let raft = root.appending("raft")
      try await FileSystem.shared.createDirectory(
        at: raft, withIntermediateDirectories: false, permissions: .ownerReadWriteExecute)
      hosting = .replica(directory: raft.string, startup: .bootstrap)
    } else {
      hosting = .client(bootstrapNode: storeID)
    }
    try await NodeConfiguration(
      version: 1, id: id, name: name, cluster: "blob-tests", storeID: storeID, replicaHosting: hosting,
      listenHost: "127.0.0.1", advertisedHost: "127.0.0.1", port: 0, seeds: seeds,
      probeIntervalMilliseconds: 200, requestTimeoutMilliseconds: 500
    ).save(path: config, overwrite: true)
    let installed = Mutex<ServiceContext?>(nil)
    let services: [ServiceInstaller] = storage.map { [blobStorage(directory: $0.string)] } ?? []
    let (events, ready) = AsyncThrowingStream<NodeIdentity, any Error>.makeStream(bufferingPolicy: .bufferingNewest(1))
    let task = Task {
      do {
        try await runNode(
          configurationPath: config, socket: socket,
          services: services + [{ context in installed.withLock { $0 = context } }]
        ) { identity in
          ready.yield(identity)
          ready.finish()
        }
      } catch {
        ready.finish(throwing: error)
      }
    }
    do {
      var iterator = events.makeAsyncIterator()
      let identity = try #require(try await iterator.next())
      let context = try #require(installed.withLock { $0 })
      return Self(address: identity.address, context: context, task: task)
    } catch {
      task.cancel()
      await task.value
      throw error
    }
  }

  func stop() async {
    task.cancel()
    await task.value
  }
}
