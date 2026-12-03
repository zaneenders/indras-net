package import ArgumentParser
import Foundation
import IndraRuntime

package struct RaftCommand: AsyncParsableCommand {
  package static let configuration = CommandConfiguration(
    commandName: "store", abstract: "Read and manage the configured store.",
    subcommands: [Status.self, Get.self, Put.self, Delete.self, AddNode.self, DropNode.self], aliases: ["raft"])

  package init() {}
}

struct StoreControl: ParsableArguments {
  @Option(help: "Private daemon control socket (or INDRA_SOCKET).") var socket: String?
  @Option(help: "Name or UUID of the Indra node hosting Raft.") var peer: String?

  func request(_ request: RaftRequest) async throws -> RaftReply {
    let socket = try await NodePaths.socket(override: socket)
    return try await NodeControl.command(
      RaftForward.commandName, input: RaftForward(peer: peer, group: nil, request: request), returning: RaftReply.self,
      socket: socket, timeout: NodeControl.commandTimeout)
  }
}

private struct WriteOptions: ParsableArguments {
  @OptionGroup var control: StoreControl
  @Option(
    name: .customLong("request-id"), parsing: .next, help: "UUID to reuse when retrying this write.", completion: nil,
    transform: { value in
      guard let id = UUID(uuidString: value) else { throw ValidationError("Expected a UUID") }
      return id
    }) var requestID: UUID

  func submit(_ request: RaftRequest) async throws {
    guard case .applied(let result) = try await control.request(request), result.requestID == requestID else {
      throw IndraError("Unexpected daemon response")
    }
    let removed = result.removed.map { " removed=\($0)" } ?? ""
    print("index=\(result.index) request_id=\(result.requestID)\(removed)")
  }
}

private struct Status: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Show committed store membership and replica progress.")
  @OptionGroup var control: StoreControl

  func run() async throws {
    switch try await control.request(.status) {
    case .status(let status):
      print(
        "store_id=\(status.group) bootstrap_node=\(status.bootstrapNode) node=\(status.node) "
          + "role=\(status.role) leader=\(status.leader ?? "-") "
          + "voters=\(status.voters) learners=\(status.readers) term=\(status.term) "
          + "commit=\(status.commitIndex) applied=\(status.appliedIndex) snapshot=\(status.snapshotIndex)"
      )
      if let membership = status.configuration {
        print("voter_ids=\(membership.voters.joined(separator: ","))")
        if let previous = membership.previousVoters { print("previous_voter_ids=\(previous.joined(separator: ","))") }
        print("learner_ids=\(membership.readers.joined(separator: ","))")
      }
    default:
      throw IndraError("Unexpected daemon response")
    }
  }
}

private struct Get: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Read an applied value.")
  @OptionGroup var control: StoreControl
  @Flag(help: "Print the value as JSON.") var json = false
  @Argument var key: String

  func run() async throws {
    guard case .value(let value) = try await control.request(.get(key: key)) else {
      throw IndraError("Unexpected daemon response")
    }
    guard let value else { throw IndraError("Key not found") }
    print(try value.formatted(asJSON: json))
  }
}

private struct Put: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Commit and apply a value.")
  @OptionGroup var options: WriteOptions
  @Flag(help: "Store a JSON object as a dictionary.") var json = false
  @Argument var key: String
  @Argument var value: String

  func run() async throws {
    let stored: RaftValue
    if json {
      do { stored = try RaftValue(documentJSON: value) } catch {
        throw ValidationError("Specify a valid JSON object with --json")
      }
    } else {
      stored = .string(value)
    }
    try await options.submit(.put(key: key, value: stored, requestID: options.requestID))
  }
}

private struct Delete: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Commit and apply a key removal.")
  @OptionGroup var options: WriteOptions
  @Argument var key: String

  func run() async throws {
    try await options.submit(.delete(key: key, requestID: options.requestID))
  }
}

private func nodeID(_ text: String) throws -> UUID {
  guard let id = UUID(uuidString: text) else { throw ValidationError("Expected a node UUID") }
  return id
}

private struct AddNode: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Admit a replica, catch it up, and commit its promotion.")
  @OptionGroup var options: WriteOptions
  @Argument(help: "Replica UUID to add.") var node: String
  @Option(help: "Voter UUID to replace.") var replace: String?

  func run() async throws {
    let id = try nodeID(node)
    let change = try replace.map { .replace(old: try nodeID($0), new: id) } ?? MembershipChange.add(id)
    try await options.submit(.changeMembership(change, requestID: options.requestID))
  }
}

private struct DropNode: AsyncParsableCommand {
  static let configuration = CommandConfiguration(abstract: "Commit the removal of voters or learners.")
  @OptionGroup var options: WriteOptions
  @Argument(help: "Replica UUIDs to remove.") var nodes: [String]

  func run() async throws {
    try await options.submit(.changeMembership(.drop(try nodes.map(nodeID)), requestID: options.requestID))
  }
}
