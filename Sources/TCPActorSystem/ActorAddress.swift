package import Foundation

package struct ActorAddress: Codable, Hashable, Sendable {
  package let endpoint: ActorEndpoint
  package let id: UUID

  package init(endpoint: ActorEndpoint, id: UUID) {
    self.endpoint = endpoint
    self.id = id
  }
}

package struct ActorEndpoint: Codable, Hashable, Sendable {
  package let host: String
  package let port: Int
  package let systemID: UUID

  package init(host: String, port: Int, systemID: UUID) {
    self.host = host
    self.port = port
    self.systemID = systemID
  }

  private enum CodingKeys: String, CodingKey {
    case host
    case port
    case systemID = "node"
  }
}
