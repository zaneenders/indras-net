public import Foundation
package import TCPActorSystem

public struct NodeIdentity: Codable, Hashable, Sendable {
  public let id: UUID
  public let name: String
  package let endpoint: ActorEndpoint
  package let build: BuildIdentity?

  public var address: PeerAddress { PeerAddress(host: endpoint.host, port: endpoint.port) }

  func validate() throws {
    try address.validate()
    try build?.validate()
    guard !name.isEmpty, name.utf8.count <= 128 else { throw IndraError("Invalid peer name") }
  }
}

package struct Member: Codable, Sendable {
  package enum State: String, Codable, Sendable { case alive, suspect, unreachable, dead }
  package let node: NodeIdentity
  package var state: State

  package init(node: NodeIdentity, state: State) {
    self.node = node
    self.state = state
  }
}

package struct NodeStatus: Codable, Sendable {
  package let node: NodeIdentity
  package let cluster: String
  package let members: [Member]
  package let seeds: [PeerAddress]
  package let retiredIDs: Set<UUID>?
  package let configurationError: String?
  package let discoveryErrors: [String: String]
}

package struct PingResult: Codable, Sendable {
  package let node: NodeIdentity
  package let milliseconds: Double
}
