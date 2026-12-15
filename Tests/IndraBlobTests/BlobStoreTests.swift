import Foundation
import IndraNode
import NIOCore
import SetuCore
import Synchronization
import TCPActorSystem
import Testing
import _NIOFileSystem

@Suite(.timeLimit(.minutes(1)))
struct BlobStoreTests {
  @Test func releasingAnAllocationFencesRetriesAndPreservesOtherOwners() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let id = UUID()
      let directory = root.appending("owned")
      let host = try await BlobNode.start(name: "host", id: id, storeID: id, seeds: [], storage: directory, root: root)
      defer { await host.stop() }
      let store = try await host.context.ownedBlobs
      for (bytes, digest) in [
        (Array("abc".utf8), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
        ([], "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
      ] {
        let source = root.appending(digest)
        try await bytes.write(
          toFileAt: source, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
        let content = try BlobRef(sha256: digest, byteCount: Int64(bytes.count))
        let a = try await store.reference(on: id, allocation: UUID(), content: content)
        let b = try await store.reference(on: id, allocation: UUID(), content: content)
        try await store.put(a, from: .file(source.string), progress: { _ in })
        try await store.put(b, from: .file(source.string), progress: { _ in })
        try await store.release(a)
        try await store.release(a)
        await #expect(throws: BlobStoreError.released) {
          try await store.put(a, from: .file(source.string), progress: { _ in })
        }
        let output = root.appending("get-" + digest)
        await #expect(throws: BlobStoreError.released) { try await store.get(a, to: output.string, progress: { _ in }) }
        try await store.get(b, to: output.string, progress: { _ in })
        #expect(try Data(contentsOf: URL(fileURLWithPath: output.string)) == Data(bytes))
        if !bytes.isEmpty {
          let racing = try await store.reference(on: id, allocation: UUID(), content: content)
          let (started, start) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
          let (resume, unblock) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
          let writer = Task {
            try await store.put(
              racing,
              from: .read { offset, limit in
                if offset == 0 {
                  start.yield(())
                  start.finish()
                  for await _ in resume { break }
                }
                return .init(bytes: bytes.dropFirst(Int(offset)).prefix(limit))
              }, progress: { _ in })
          }
          for await _ in started { break }
          do { try await store.release(racing) } catch {
            unblock.finish()
            _ = await writer.result
            throw error
          }
          unblock.finish()
          await #expect(throws: BlobStoreError.released) { try await writer.value }
          await #expect(throws: BlobStoreError.released) {
            try await store.get(racing, to: root.appending("released").string, progress: { _ in })
          }
        }
        // Releasing an intent before its first successful transfer must also be irreversible.
        let pending = try await store.reference(on: id, allocation: UUID(), content: content)
        try await store.release(pending)
        await #expect(throws: BlobStoreError.released) {
          try await store.put(pending, from: .file(source.string), progress: { _ in })
        }
      }
    }
  }

  @Test func ownedReferencesStayBoundToTheirStorageAcrossDirectoryChanges() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let id = UUID()
      let original = root.appending("original")
      let host = try await BlobNode.start(name: "host", id: id, storeID: id, seeds: [], storage: original, root: root)
      defer { await host.stop() }
      let config = host.context.configurationPath
      let store = try await host.context.ownedBlobs
      let source = root.appending("source")
      try await Array("abc".utf8).write(
        toFileAt: source, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      let content = try BlobRef(
        sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", byteCount: 3)
      let released = try await store.reference(on: id, allocation: UUID(), content: content)
      let live = try await store.reference(on: id, allocation: UUID(), content: content)
      try await store.put(live, from: .file(source.string), progress: { _ in })
      try await store.release(released)
      await host.stop()

      try await NodeConfiguration.update(path: config) { $0.services.blobDirectory = root.appending("new").string }
      let replacement = try await BlobNode.launch(configuration: NodeConfigurationFile(loading: config))
      defer { await replacement.stop() }
      let other = try await replacement.context.ownedBlobs
      await #expect(throws: BlobStoreError.unavailable) {
        try await other.put(released, from: .file(source.string), progress: { _ in })
      }
      await #expect(throws: BlobStoreError.unavailable) { try await other.release(live) }
      let fresh = try await other.reference(on: id, allocation: live.allocation, content: content)
      #expect(fresh.storageID != live.storageID)
      try await other.put(fresh, from: .file(source.string), progress: { _ in })
      let output = root.appending("output").string
      await #expect(throws: BlobStoreError.unavailable) { try await other.get(live, to: output, progress: { _ in }) }
      await replacement.stop()

      try await NodeConfiguration.update(path: config) { $0.services.blobDirectory = original.string }
      let restarted = try await BlobNode.launch(configuration: NodeConfigurationFile(loading: config))
      defer { await restarted.stop() }
      let restored = try await restarted.context.ownedBlobs
      try await restored.get(live, to: output, progress: { _ in })
      await #expect(throws: BlobStoreError.released) {
        try await restored.put(released, from: .file(source.string), progress: { _ in })
      }
    }
  }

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
      let secondID = UUID()
      let second = try await BlobNode.start(
        name: "second", id: secondID, storeID: storeID, seeds: [reader.address],
        storage: root.appending("second-blobs"),
        root: root)
      defer { await second.stop() }
      let otherID = UUID()
      let other = try await BlobNode.start(
        name: "other", id: otherID, storeID: UUID(), seeds: [reader.address], storage: root.appending("other-blobs"),
        root: root)
      defer { await other.stop() }

      let discovery = ContinuousClock.now + .seconds(15)
      for context in [first.context, second.context, reader.context] {
        while await context.receptionist.services().filter({
          ($0.node.id == firstID || $0.node.id == secondID) && $0.registration.key.hasPrefix("indra.blobs.")
        }).count < 2 {
          guard ContinuousClock.now < discovery else { throw BlobStoreError.unavailable }
          try await Task.sleep(for: .milliseconds(50))
        }
      }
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
      let allocation = UUID()
      let remote = try await reader.context.ownedBlobs.reference(on: firstID, allocation: allocation, content: ref)
      #expect(try await first.context.ownedBlobs.reference(on: firstID, allocation: allocation, content: ref) == remote)
      #expect(try await blobs.put(fileAt: source.string, copies: 2) == ref)
      let uploads = reader.context.actorSystem.transfers.monitor.snapshot().recent
      #expect(uploads.count { $0.kind == .blob && $0.direction == .send } == 1)
      _ = try await FileSystem.shared.removeItem(at: source, strategy: .sequential, recursively: false)
      let missing = firstStorage.appending(ref.sha256)
      _ = try await FileSystem.shared.removeItem(at: missing, strategy: .sequential, recursively: false)
      #expect(try await blobs.repair(sha256: ref.sha256) == ref)
      #expect(try await [UInt8](contentsOf: missing, maximumSizeAllowed: .bytes(1_200_002)) == bytes)
      let repaired = first.context.actorSystem.transfers.monitor.snapshot().recent
      #expect(repaired.first?.kind == .blob && repaired.first?.direction == .receive)
      #expect(repaired.first?.peer == "\(second.address.host):\(second.address.port)")
      // The third host must be discoverable before asserting it cannot count toward this store's copies.
      while await !reader.context.receptionist.services().contains(where: {
        $0.node.id == otherID && $0.registration.key.hasPrefix("indra.blobs.")
      }) {
        guard ContinuousClock.now < deadline else { throw IndraError("Other store's blob host was not discovered") }
        try await Task.sleep(for: .milliseconds(50))
      }
      await #expect(throws: BlobStoreError.insufficientCopies) {
        try await blobs.put(fileAt: missing.string, copies: 3)
      }
      await #expect(throws: BlobStoreError.insufficientCopies) { try await blobs.repair(sha256: ref.sha256) }
      let saved = try JSONEncoder().encode(ref)
      let observed = try #require(try await second.context.blobs.replicas(of: ref.sha256))
      await first.stop()
      let survivingCopy = root.appending("surviving-copy")
      try await blobs.get(ref, to: survivingCopy.string)
      let received = try await [UInt8](contentsOf: survivingCopy, maximumSizeAllowed: .bytes(1_200_002))
      #expect(received.elementsEqual(bytes))

      await second.stop()
      let catalog = try #require(try await blobs.replicas(of: ref.sha256))
      #expect(catalog == observed)
      #expect(catalog.blob == ref)
      #expect(catalog.targetCopies == 3)
      #expect(catalog.nodeIDs.count == 2)
      #expect(Set(catalog.nodeIDs) == [firstID, secondID])
      for id in [firstID, secondID] {
        let inventory = try await blobs.inventory(on: id, after: nil, limit: 10)
        #expect(inventory.entries == [catalog])
        #expect(inventory.nextCursor == nil)
      }
      #expect(try await blobs.inventory(on: otherID, after: nil, limit: 10).entries.isEmpty)
      await reader.stop()
      // A fresh client can fetch by reference from a restarted storage host while the sole voter is down.
      _ = try await NodeConfiguration.update(path: first.context.configurationPath) { $0.seeds = [] }
      let restarted = try await BlobNode.launch(
        configuration: NodeConfigurationFile(loading: first.context.configurationPath))
      defer { await restarted.stop() }
      let downloader = try await BlobNode.start(
        name: "downloader", id: UUID(), storeID: storeID, seeds: [restarted.address], storage: nil, root: root)
      defer { await downloader.stop() }
      let downloads = try await downloader.context.blobs
      let restored = try JSONDecoder().decode(BlobRef.self, from: saved)
      let restartedCopy = root.appending("restarted-copy")
      let discoveryDeadline = ContinuousClock.now + .seconds(15)
      while true {
        do {
          try await downloads.get(restored, to: restartedCopy.string)
          break
        } catch BlobStoreError.unavailable where ContinuousClock.now < discoveryDeadline {
          try await Task.sleep(for: .milliseconds(50))
        }
      }
      let persisted = try await [UInt8](contentsOf: restartedCopy, maximumSizeAllowed: .bytes(1_200_002))
      #expect(persisted.elementsEqual(bytes))
    }
  }

  @Test func partialPlacementIsRecordedAndInventorySurvivesCatalogRestart() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let id = UUID()
      let host = try await BlobNode.start(
        name: "host", id: id, storeID: id, seeds: [], storage: root.appending("blobs"), root: root)
      defer { await host.stop() }
      let blobs = try await host.context.blobs
      let source = root.appending("source")
      try await Array("abc".utf8).write(
        toFileAt: source, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      let ref = try BlobRef(sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", byteCount: 3)
      await #expect(throws: BlobStoreError.invalidReference) { try await blobs.replicas(of: "../blob") }
      #expect(try await blobs.replicas(of: ref.sha256) == nil)
      await #expect(throws: BlobStoreError.insufficientCopies) { try await blobs.put(fileAt: source.string, copies: 2) }
      let partial = try #require(try await blobs.replicas(of: ref.sha256))
      #expect(partial.blob == ref)
      #expect(partial.nodeIDs == [id])
      #expect(partial.targetCopies == 2)

      let emptyFile = root.appending("empty")
      try await [UInt8]().write(
        toFileAt: emptyFile, absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      let empty = try await blobs.put(fileAt: emptyFile.string, copies: 1)
      let first = try await blobs.inventory(on: id, after: nil, limit: 1)
      let cursor = try #require(first.nextCursor)
      #expect(first.entries.count == 1)
      #expect(try await blobs.put(fileAt: source.string, copies: 1) == ref)
      let last = try await blobs.inventory(on: id, after: cursor, limit: 1)
      #expect(last.entries.count == 1)
      #expect(last.nextCursor == nil)
      let entries = first.entries + last.entries
      #expect(Set(entries.map(\.blob)) == [ref, empty])
      #expect(entries.first(where: { $0.blob == ref })?.targetCopies == 2)
      #expect(entries.first(where: { $0.blob == empty })?.targetCopies == 1)
      await #expect(throws: StateReadError.invalidCursor) {
        try await blobs.inventory(on: UUID(), after: cursor, limit: 1)
      }
      await #expect(throws: BlobStoreError.insufficientCopies) { try await blobs.put(fileAt: source.string, copies: 3) }
      await #expect(throws: StateReadError.snapshotChanged) {
        try await blobs.inventory(on: id, after: cursor, limit: 1)
      }
      await host.stop()

      _ = try await NodeConfiguration.update(path: host.context.configurationPath) { $0.services.blobDirectory = nil }
      let restarted = try await BlobNode.launch(
        configuration: NodeConfigurationFile(loading: host.context.configurationPath))
      defer { await restarted.stop() }
      let catalog = try await restarted.context.blobs
      let saved = try #require(try await catalog.replicas(of: ref.sha256))
      #expect(saved.nodeIDs == [id])
      #expect(saved.targetCopies == 3)
      let inventory = try await catalog.inventory(on: id, after: nil, limit: 10)
      #expect(Set(inventory.entries.map(\.blob)) == [ref, empty])
      #expect(inventory.nextCursor == nil)

      try await Array("a".utf8).write(
        toFileAt: source, absoluteOffset: 0, options: .newFile(replaceExisting: true, permissions: nil))
      await #expect(throws: BlobStoreError.insufficientCopies) {
        try await catalog.put(fileAt: source.string, copies: 1)
      }
      #expect(try await catalog.replicas(of: "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb") == nil)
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
      await #expect(throws: BlobStoreError.unavailable) { try await blobs.repair(sha256: ref.sha256) }
      await #expect(throws: BlobStoreError.invalidReference) { try await blobs.repair(sha256: "../invalid") }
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
    let configuration = NodeConfiguration(
      id: id, name: name, cluster: "blob-tests", storeID: storeID,
      services: .init(replicaHosting: hosting, blobDirectory: storage?.string, setuDirectory: nil),
      controlSocket: socket,
      listenHost: "127.0.0.1", advertisedHost: "127.0.0.1", port: 0, seeds: seeds,
      probeIntervalMilliseconds: 200, requestTimeoutMilliseconds: 500
    )
    return try await launch(configuration: configuration.create(path: config))
  }

  static func launch(configuration: NodeConfigurationFile) async throws -> Self {
    let installed = Mutex<ServiceContext?>(nil)
    let (events, ready) = AsyncThrowingStream<NodeIdentity, any Error>.makeStream(bufferingPolicy: .bufferingNewest(1))
    let task = Task {
      do {
        try await runNode(
          configuration: configuration,
          services: [{ context in installed.withLock { $0 = context } }]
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
