package import Foundation

package enum ClientSubmit: Sendable {
  package enum Status: UInt8, Codable, Equatable, Sendable {
    case ok = 1
    case notLeader = 2
    case aborted = 3
    case commandTooLarge = 4
  }

  package struct Reply: Codable, Equatable, Sendable {
    package let requestId: UInt64
    package let status: Status
    package let leaderId: PeerId?
    package let logIndex: LogIndex
    package let result: Data?

    package init(
      requestId: UInt64, status: Status, leaderId: PeerId?, logIndex: LogIndex, result: Data?
    ) {
      self.requestId = requestId
      self.status = status
      self.leaderId = leaderId
      self.logIndex = logIndex
      self.result = result
    }
  }

  package struct Args: Codable, Equatable, Sendable {
    package let requestId: UInt64
    package let command: Data
    package let traceHeaders: [String: String]

    package enum Action: Equatable, Sendable {
      case sendClientSubmitReply(to: PeerId, reply: Reply)
      case clientWriteAppended(logIndex: LogIndex, requestId: UInt64, client: PeerId)
      case sendAppendEntry(to: PeerId, args: AppendEntries.Args)
      case apply(entry: LogEntry, atIndex: LogIndex)
      case persist
    }

    package init(requestId: UInt64, command: Data, traceHeaders: [String: String]) {
      self.requestId = requestId
      self.command = command
      self.traceHeaders = traceHeaders
    }
  }
}
