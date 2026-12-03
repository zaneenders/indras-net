package import Foundation

package enum InstallSnapshot: Sendable {
  package struct Args: Codable, Equatable, Sendable {
    package let term: Term
    package let rpcId: UInt64
    package let leaderId: PeerId
    package let lastIncludedIndex: LogIndex
    package let lastIncludedTerm: Term
    package let offset: UInt64
    package let totalLength: UInt64
    /// The shell verifies this digest; the transition core treats it as opaque.
    package let checksum: Data
    package let data: Data

    package static let checksumLength = 32
    package static func basePayloadLength(leaderId: PeerId) -> Int { 56 + checksumLength + leaderId.utf8.count }

    package init(
      term: Term, rpcId: UInt64, leaderId: PeerId, lastIncludedIndex: LogIndex,
      lastIncludedTerm: Term, offset: UInt64, totalLength: UInt64, checksum: Data, data: Data
    ) {
      self.term = term
      self.rpcId = rpcId
      self.leaderId = leaderId
      self.lastIncludedIndex = lastIncludedIndex
      self.lastIncludedTerm = lastIncludedTerm
      self.offset = offset
      self.totalLength = totalLength
      self.checksum = checksum
      self.data = data
    }
  }

  package struct Reply: Codable, Equatable, Sendable {
    package let term: Term
    package let rpcId: UInt64
    /// Echoed request boundary, checked before the leader credits replication.
    package let lastIncludedIndex: LogIndex
    package let nextOffset: UInt64
    package let installed: Bool

    package init(term: Term, rpcId: UInt64, lastIncludedIndex: LogIndex, nextOffset: UInt64, installed: Bool) {
      self.term = term
      self.rpcId = rpcId
      self.lastIncludedIndex = lastIncludedIndex
      self.nextOffset = nextOffset
      self.installed = installed
    }
  }
}
