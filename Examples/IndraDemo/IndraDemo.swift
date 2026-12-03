import ArgumentParser
import Foundation
import IndraNode
import IndraRaft
import UnixSignals
import _NIOFileSystem

struct DemoWorker: Sendable {
  let name: String
  let slots: Int
  let isReplica: Bool

  static let maxSlots = StoreService.maximumWorkerSlots

  static func validate(slots: Int) throws {
    guard (0...maxSlots).contains(slots) else {
      throw IndraError("Worker slots per node must be between 0 and \(maxSlots).")
    }
  }
}

@main
struct IndraDemo: AsyncParsableCommand {
  enum Action: String, Codable, ExpressibleByArgument, Sendable {
    case live, start, submit, show, work, failover
    case addVoter = "add-voter"
    case removeVoter = "remove-voter"
    case addWorker = "add-worker"
    case removeWorker = "remove-worker"
  }

  static let configuration = CommandConfiguration(
    commandName: "IndraDemo",
    abstract: "Explore a live Raft store with dedicated workers and optional workers on voters.",
    discussion: "Run with no arguments for the interactive dashboard. Use start for a headless cluster.")

  @Argument(help: "Demo action.") var action: Action = .live
  @Option(help: "Demo control socket for headless commands (or INDRA_SOCKET).") var socket: String?
  @Option(help: "At startup, enable packing on a voter, e.g. --voter-worker alpha=4. Repeat for other voters.")
  var voterWorker: [String] = []
  @Option(help: "Packing slots on the new node for add-voter. Zero creates a voter-only node.")
  var slots: Int?

  private static let commandName = "indra.demo.order.v1"
  private static let addVoterCommand = "indra.demo.add-voter.v1"
  private enum Event { case serving, finished }

  func run() async throws {
    if action == .live || action == .start {
      guard socket == nil else { throw ValidationError("Starting a demo creates its own temporary socket.") }
      guard slots == nil else { throw ValidationError("Use --slots with add-voter, or --voter-worker at startup.") }
      try await Self.start(interactive: action == .live, voterSlots: initialWorkerSlots())
    } else {
      guard voterWorker.isEmpty else { throw ValidationError("--voter-worker applies to live and start.") }
      guard slots == nil || action == .addVoter else { throw ValidationError("--slots applies to add-voter.") }
      guard let path = socket ?? ProcessInfo.processInfo.environment["INDRA_SOCKET"], path.hasPrefix("/") else {
        throw ValidationError("Set INDRA_SOCKET to the demo's client socket, or pass --socket.")
      }
      if let slots {
        try DemoWorker.validate(slots: slots)
        print(
          try await NodeControl.command(
            Self.addVoterCommand, input: slots, returning: String.self, socket: path, timeout: .seconds(65)))
        return
      }
      print(
        try await NodeControl.command(
          Self.commandName, input: action, returning: String.self, socket: path, timeout: .seconds(65)))
    }
  }

  private func initialWorkerSlots() throws -> [String: Int] {
    var result: [String: Int] = [:]
    for assignment in voterWorker {
      let parts = assignment.split(separator: "=", omittingEmptySubsequences: false)
      guard parts.count == 2, let slots = Int(parts[1]) else {
        throw ValidationError("Expected a voter name and slot count, e.g. --voter-worker alpha=4.")
      }
      let name = String(parts[0])
      guard DemoCluster.initialVoterNames.contains(name) else {
        throw ValidationError("Startup voters are \(DemoCluster.initialVoterNames.joined(separator: ", ")).")
      }
      try DemoWorker.validate(slots: slots)
      guard result.updateValue(slots, forKey: name) == nil else {
        throw ValidationError("Specify --voter-worker only once for \(name).")
      }
    }
    return result
  }

  private static func start(interactive: Bool, voterSlots: [String: Int]) async throws {
    let signals = await UnixSignalsSequence(trapping: [.sigint, .sigterm])
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: FilePath("/tmp"), options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { directory, root in
      try await directory.replacePermissions(.ownerReadWriteExecute)
      let cluster = DemoCluster()
      let orders = DemoOrders()
      let socket = root.appending("client/control.sock").string
      let feed = DemoFeed(cluster: cluster, orders: orders, socket: socket)
      let (contexts, ready) = AsyncStream<ServiceContext>.makeStream(bufferingPolicy: .bufferingNewest(1))
      defer { await withTaskCancellationShield { await cluster.stop() } }
      let installer: ServiceInstaller = { context in
        try await context.receptionist.registerCommand(addVoterCommand) { (slots: Int) in
          try await cluster.addVoter(slots: slots)
        }
        try await context.receptionist.registerCommand(commandName) { (action: Action) -> String in
          switch action {
          case .submit: try await orders.submit(in: context)
          case .show: try await orders.show(in: context)
          case .work:
            await cluster.describeWorkers()
          case .failover: try await cluster.stopLeader()
          case .addVoter: try await cluster.addVoter(slots: 0)
          case .removeVoter: try await cluster.removeVoter()
          case .addWorker: try await cluster.addWorker()
          case .removeWorker: try await cluster.removeWorker()
          case .live, .start: throw IndraError("The demo is already running.")
          }
        }
        ready.yield(context)
        ready.finish()
      }
      print("Starting three Raft voters and two dedicated worker nodes on loopback…")
      do {
        try await withThrowingTaskGroup(of: Event.self) { tasks in
          tasks.addTask {
            try await cluster.start(
              in: root, clientServices: [installer], workerServices: { [orders.worker(named: $0, maxConcurrent: $1)] },
              voterSlots: voterSlots)
            guard interactive else {
              print("Headless demo ready. Press Ctrl-C to stop.\nexport INDRA_SOCKET=\(socket)")
              return .serving
            }
            var iterator = contexts.makeAsyncIterator()
            guard let context = await iterator.next() else { throw CancellationError() }
            try await runDemoDashboard {
              try await feed.read(in: context)
            } perform: { action in
              switch action {
              case .enqueue: try await orders.create(in: context)
              case .addVoter(let slots): try await cluster.addVoter(slots: slots)
              case .removeVoter: try await cluster.removeVoter()
              case .failover: try await cluster.stopLeader()
              case .addWorker: try await cluster.addWorker()
              case .removeWorker: try await cluster.removeWorker()
              }
            }
            return .finished
          }
          tasks.addTask {
            var iterator = signals.makeAsyncIterator()
            _ = await iterator.next()
            return .finished
          }
          defer { tasks.cancelAll() }
          if try await tasks.next() == .serving { _ = try await tasks.next() }
        }
      } catch is CancellationError {}
    }
  }
}
