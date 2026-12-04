import ArgumentParser
import Foundation
import IndraNode
import _NIOFileSystem

struct BlobCommand: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    commandName: "blob", abstract: "Store and retrieve immutable files.", subcommands: [Put.self, Get.self])

  fileprivate static let controlName = "indra.blob.control"
  static let install: ServiceInstaller = { context in
    let transfers = try await BlobTransfers(store: context.blobs)
    try await context.receptionist.registerCommand(controlName) { request in try await transfers.handle(request) }
    try await context.onShutdown { await transfers.stop() }
  }
}

private enum BlobRequest: Codable, Sendable {
  case put(path: String, copies: Int)
  case get(BlobRef, path: String)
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
    let socket = try await NodePaths.socket(override: socket)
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

private struct Put: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Store a file and print its blob reference as JSON.")
  @OptionGroup var control: BlobControl
  @Argument(help: "Source file.") var file: String
  @Option(help: "Number of distinct storage nodes that must confirm a copy.") var copies: Int

  func run() async throws {
    guard copies > 0 else { throw ValidationError("--copies must be positive") }
    let path = try await absolutePath(FilePath(file))
    let ref = try await control.run(.put(path: path.string, copies: copies))
    let encoder = JSONEncoder()
    encoder.outputFormatting = [.sortedKeys]
    print(String(decoding: try encoder.encode(ref), as: UTF8.self))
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
