package struct RequestIdentity: Codable, Hashable, Sendable {
  package let client: PeerId
  package let requestId: UInt64

  package init(client: PeerId, requestId: UInt64) {
    self.client = client
    self.requestId = requestId
  }
}
