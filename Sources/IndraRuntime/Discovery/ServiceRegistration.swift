package import Distributed
package import TCPActorSystem

package struct ServiceKey<Act>: Hashable, Sendable
where Act: DistributedActor, Act.ActorSystem == TCPActorSystem {
  package let name: String

  package init(_ name: String) {
    self.name = name
  }
}

package struct ServiceRegistration: Codable, Hashable, Sendable {
  package let key: String
  package let actorType: String
  package let address: ActorAddress

  func validate(owner: NodeIdentity) throws {
    guard !key.isEmpty, key.utf8.count <= 128,
      !actorType.isEmpty, actorType.utf8.count <= 1024,
      address.endpoint == owner.endpoint
    else { throw IndraError("Invalid service registration") }
  }
}

package struct DiscoveredService: Codable, Hashable, Sendable {
  package let node: NodeIdentity
  package let registration: ServiceRegistration
}
