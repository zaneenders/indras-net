package import Foundation

package struct AppliedRequest: Codable, Equatable, Sendable {
  package let identity: RequestIdentity
  package let index: LogIndex
  package let result: Data

  package init(identity: RequestIdentity, index: LogIndex, result: Data) {
    self.identity = identity
    self.index = index
    self.result = result
  }
}

/// Application state and retry results at one committed log boundary.
package struct RaftSnapshot: Codable, Equatable, Sendable {
  package let version: Int
  package let lastIncludedIndex: LogIndex
  package let lastIncludedTerm: Term
  package let applicationState: Data
  package let requests: [AppliedRequest]
  package let membership: ClusterMembership?

  package init(
    lastIncludedIndex: LogIndex, lastIncludedTerm: Term, applicationState: Data, requests: [AppliedRequest],
    membership: ClusterMembership?
  ) {
    self.version = 1
    self.lastIncludedIndex = lastIncludedIndex
    self.lastIncludedTerm = lastIncludedTerm
    self.applicationState = applicationState
    self.requests = requests
    self.membership = membership
  }

  package func validate() throws {
    guard version == 1, lastIncludedIndex > 0, lastIncludedIndex < LogIndex.max, lastIncludedTerm > 0 else {
      throw StateValidationError.invalidState
    }
    try membership?.validate()
    var identities: Set<RequestIdentity> = []
    for request in requests {
      guard request.index > 0, request.index <= lastIncludedIndex,
        request.result.count <= Int(RaftLimits.maximumPayloadLength) - 35,
        identities.insert(request.identity).inserted
      else { throw StateValidationError.invalidState }
    }
  }
}
