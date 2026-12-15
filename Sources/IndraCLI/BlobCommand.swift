import ArgumentParser
import Foundation
import IndraBlob
import IndraNode
import _NIOFileSystem

struct BlobCommand: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    commandName: "blob", abstract: "Store and retrieve immutable files.",
    subcommands: [Put.self, Get.self, Repair.self, Replicas.self, Inventory.self])

  fileprivate static let controlName = "indra.blob.control"
  fileprivate static let catalogName = "indra.blob.catalog"
  static let install: ServiceInstaller = { context in
    let store = try await context.blobs
    let transfers = BlobTransfers(store: store)
    try await context.receptionist.registerCommand(controlName) { request in try await transfers.handle(request) }
    let receptionist = context.receptionist
    let serviceKey = BlobService.serviceKey(storeID: context.storeID)
    try await receptionist.registerCommand(catalogName) { (query: CatalogQuery) in
      let entries: [BlobReplicas]
      let next: StateCursor?
      switch query {
      case .replicas(let sha256):
        guard let record = try await store.replicas(of: sha256) else {
          throw IndraError("No replica record for this blob")
        }
        (entries, next) = ([record], nil)
      case .inventory(let node, let after, let limit):
        do {
          let page = try await store.inventory(on: node, after: after, limit: limit)
          (entries, next) = (page.entries, page.nextCursor)
        } catch StateReadError.snapshotChanged {
          throw IndraError("Inventory changed. Restart the listing from its first page.")
        }
      }
      let registrations = await receptionist.services(for: serviceKey)
      let recorded = Set(entries.flatMap(\.nodeIDs))
      return try CatalogPage(
        entries: entries, registered: recorded.intersection(registrations.map(\.node.id)),
        nextCursor: next.map { try JSONEncoder().encode($0).base64EncodedString() })
    }
    try await context.onShutdown { await transfers.stop() }
  }
}

private enum BlobRequest: Codable, Sendable {
  case put(path: String, copies: Int)
  case get(BlobRef, path: String)
  case repair(String)
  case poll(UUID)
}

private enum BlobReply: Codable, Sendable {
  case running(UUID)
  case finished(BlobRef)
}

private actor BlobTransfers {
  let store: any BlobStore
  var running: [UUID: Task<Void, Never>] = [:]
  var finished: [UUID: (result: Result<BlobRef, any Error>, expires: ContinuousClock.Instant)] = [:]
  var stopped = false

  init(store: any BlobStore) { self.store = store }

  func handle(_ request: BlobRequest) throws -> BlobReply {
    guard !stopped else { throw IndraError("Blob transfers are stopping") }
    switch request {
    case .put(let path, let copies):
      return try start { [store] in try await store.put(fileAt: path, copies: copies) }
    case .repair(let digest):
      return try start { [store] in try await store.repair(sha256: digest) }
    case .get(let blob, let path):
      return try start { [store] in
        try await store.get(blob, to: path)
        return blob
      }
    case .poll(let id):
      if let done = finished.removeValue(forKey: id) { return try .finished(done.result.get()) }
      guard running[id] != nil else { throw IndraError("Unknown or expired blob transfer") }
      return .running(id)
    }
  }

  private func start(_ transfer: @escaping @Sendable () async throws -> BlobRef) throws -> BlobReply {
    finished = finished.filter { $0.value.expires > .now }
    guard running.count < 8, running.count + finished.count < 128 else { throw IndraError("Blob transfers are busy") }
    let id = UUID()
    running[id] = Task {
      let result: Result<BlobRef, any Error>
      do { result = .success(try await transfer()) } catch { result = .failure(error) }
      finished[id] = (result, .now + .seconds(300))
      running[id] = nil
    }
    return .running(id)
  }

  func stop() async {
    stopped = true
    let tasks = Array(running.values)
    for task in tasks { task.cancel() }
    for task in tasks { await task.value }
    finished.removeAll()
  }
}

private struct BlobControl: ParsableArguments {
  @Option(help: "Private daemon control socket (or INDRA_SOCKET).") var socket: String?

  func run(_ request: BlobRequest) async throws -> BlobRef {
    let socket = try await NodePaths.current.socket(override: socket)
    var next = request
    while true {
      let reply = try await NodeControl.command(
        BlobCommand.controlName, input: next, returning: BlobReply.self, socket: socket,
        timeout: NodeControl.commandTimeout)
      switch reply {
      case .finished(let blob): return blob
      case .running(let id):
        try await Task.sleep(for: .milliseconds(250))
        next = .poll(id)
      }
    }
  }
}

private struct CatalogPage: Codable, Sendable {
  let entries: [BlobReplicas]
  let registered: Set<UUID>
  let nextCursor: String?
}

private enum CatalogQuery: Codable, Sendable {
  case replicas(String)
  case inventory(UUID, after: StateCursor?, limit: Int)

  func read(socket: String?) async throws -> ReportPage {
    let socket = try await NodePaths.current.socket(override: socket)
    let page = try await NodeControl.command(
      BlobCommand.catalogName, input: self, returning: CatalogPage.self, socket: socket,
      timeout: NodeControl.commandTimeout)
    guard
      case .status(let status) = try await NodeControl.request(
        .status, socket: socket, timeout: NodeControl.commandTimeout)
    else { throw IndraError("Unexpected daemon response") }
    var membership: [UUID: String] = [:]
    for member in status.members { membership[member.node.id] = member.state.rawValue }
    membership[status.node.id] = "local"
    let stopping: UUID? = if case .inventory(let id, _, _) = self { id } else { nil }
    let entries = page.entries.map { record in
      let nodes = record.nodeIDs.map { id in
        ReplicaReport.Node(id: id, membership: membership[id] ?? "unknown", registered: page.registered.contains(id))
      }
      let reachable = nodes.filter { $0.registered && ($0.membership == "alive" || $0.membership == "local") }
      return ReplicaReport(
        blob: record.blob, targetCopies: record.targetCopies, recordedReplicas: nodes,
        current: CopyHealth(reachable: reachable.count, target: record.targetCopies),
        ifNodeStops: stopping.map { node in
          CopyHealth(reachable: reachable.count { $0.id != node }, target: record.targetCopies)
        })
    }
    return ReportPage(node: stopping, entries: entries, nextCursor: page.nextCursor)
  }
}

private struct CopyHealth: Encodable {
  let reachable: Int
  let risks: [String]

  init(reachable: Int, target: Int) {
    self.reachable = reachable
    var risks: [String] = []
    if reachable == 0 { risks.append("no reachable copies") }
    if reachable == 1 { risks.append("last reachable copy") }
    if reachable < target { risks.append("below target") }
    self.risks = risks
  }
}

private struct ReplicaReport: Encodable {
  struct Node: Encodable {
    let id: UUID
    let membership: String
    let registered: Bool
  }
  let blob: BlobRef
  let targetCopies: Int
  let recordedReplicas: [Node]
  let current: CopyHealth
  let ifNodeStops: CopyHealth?
}

private struct ReportPage: Encodable {
  let node: UUID?
  let entries: [ReplicaReport]
  let nextCursor: String?
}

private struct Replicas: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Show recorded copies and current blob-host reachability.",
    discussion: "Reachable counts recorded nodes that advertise blob storage and are local or marked alive.")
  @OptionGroup var options: LocalOptions
  @Argument(help: "Lowercase SHA-256 digest.") var sha256: String

  func run() async throws {
    guard BlobRef.isValidSHA256(sha256) else { throw ValidationError("Expected a lowercase SHA-256 digest") }
    guard let report = try await CatalogQuery.replicas(sha256).read(socket: options.socket).entries.first else {
      throw IndraError("Missing blob replica record")
    }
    if options.json { return try printBlobJSON(report) }
    print("sha256=\(report.blob.sha256) bytes=\(report.blob.byteCount)")
    print(
      "target=\(report.targetCopies) recorded=\(report.recordedReplicas.count) reachable=\(report.current.reachable)")
    if !report.current.risks.isEmpty { print("Risk: " + report.current.risks.joined(separator: ", ")) }
    print("RECORDED NODE  MEMBERSHIP  BLOB SERVICE")
    for node in report.recordedReplicas {
      print("\(node.id)  \(node.membership)  \(node.registered ? "registered" : "unregistered")")
    }
  }
}

private struct Inventory: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Show one page of recorded blobs and how stopping this node affects their reachable copies.",
    discussion: "Reachable counts recorded nodes that advertise blob storage and are local or marked alive.")
  @OptionGroup var options: LocalOptions
  @Argument(help: "Storage node UUID.") var node: String
  @Option(help: "Maximum blobs per page (1...100).") var limit: Int = 100
  @Option(help: "Continuation token from the preceding page.") var cursor: String?

  func run() async throws {
    guard let node = UUID(uuidString: node) else { throw ValidationError("Expected a storage node UUID") }
    guard (1...100).contains(limit) else { throw ValidationError("--limit must be between 1 and 100") }
    let after = try cursor.map { token in
      guard let data = Data(base64Encoded: token), let cursor = try? JSONDecoder().decode(StateCursor.self, from: data)
      else { throw ValidationError("Invalid inventory cursor") }
      return cursor
    }
    let page = try await CatalogQuery.inventory(node, after: after, limit: limit).read(socket: options.socket)
    if options.json { return try printBlobJSON(page) }
    print("SHA256  BYTES  TARGET  RECORDED  REGISTERED  REACHABLE  AFTER STOP  RISK AFTER STOP")
    for entry in page.entries {
      guard let after = entry.ifNodeStops else { throw IndraError("Missing shutdown projection") }
      let risk = after.risks.isEmpty ? "-" : after.risks.joined(separator: ", ")
      print(
        "\(entry.blob.sha256)  \(entry.blob.byteCount)  \(entry.targetCopies)  \(entry.recordedReplicas.count)  "
          + "\(entry.recordedReplicas.count(where: \.registered))  \(entry.current.reachable)  \(after.reachable)  \(risk)"
      )
    }
    if let cursor = page.nextCursor { print("next_cursor=\(cursor)") }
  }
}

private func printBlobJSON(_ value: some Encodable) throws {
  let encoder = JSONEncoder()
  encoder.outputFormatting = [.sortedKeys]
  print(String(decoding: try encoder.encode(value), as: UTF8.self))
}

private struct Repair: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Restore the target copy count from a verified replica.")
  @OptionGroup var control: BlobControl
  @Argument(help: "Lowercase SHA-256 digest.") var sha256: String

  func run() async throws {
    guard BlobRef.isValidSHA256(sha256) else { throw ValidationError("Expected a lowercase SHA-256 digest") }
    try await printBlobJSON(control.run(.repair(sha256)))
  }
}

private struct Put: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Store a file and print its blob reference as JSON.")
  @OptionGroup var control: BlobControl
  @Argument(help: "Source file.") var file: String
  @Option(help: "Number of distinct storage nodes that must confirm a copy.") var copies: Int

  func run() async throws {
    guard copies > 0 else { throw ValidationError("--copies must be positive") }
    let path = try await absolutePath(FilePath(file))
    let ref = try await control.run(.put(path: path.string, copies: copies))
    try printBlobJSON(ref)
  }
}

private struct Get: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Verify a stored blob and write it to a new file.")
  @OptionGroup var control: BlobControl
  @Argument(help: "Lowercase SHA-256 digest.") var sha256: String
  @Option(help: "Byte count from the blob reference.") var bytes: Int64
  @Option(help: "Unused destination file path.") var output: String

  func run() async throws {
    let blob = try BlobRef(sha256: sha256, byteCount: bytes)
    let path = try await absolutePath(FilePath(output))
    _ = try await control.run(.get(blob, path: path.string))
  }
}
