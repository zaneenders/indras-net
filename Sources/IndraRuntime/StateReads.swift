import TCPActorSystem

@_exported public import enum BTree.AttributeValue
@_exported public import typealias BTree.Document
package import struct Foundation.Data

public enum StateValue: Codable, Sendable, Equatable {
  case string(String)
  case document(Document)

  // A scalar string and a typed document have distinct wire representations.
  public init(from decoder: any Decoder) throws {
    let container = try decoder.singleValueContainer()
    if let text = try? container.decode(String.self) {
      self = .string(text)
    } else {
      self = .document(try container.decode(Document.self))
    }
  }

  public func encode(to encoder: any Encoder) throws {
    var container = encoder.singleValueContainer()
    switch self {
    case .string(let text): try container.encode(text)
    case .document(let document): try container.encode(document)
    }
  }
}

public struct StateEntry: Codable, Equatable, Sendable {
  public let key: String
  public let value: StateValue

  package init(key: String, value: StateValue) {
    self.key = key
    self.value = value
  }
}

public struct StateCursor: Codable, Equatable, Sendable {
  package let queryDigest: Data
  package let generation: UInt64
  package let after: String

  package init(queryDigest: Data, generation: UInt64, after: String) {
    self.queryDigest = queryDigest
    self.generation = generation
    self.after = after
  }
}

public struct StatePage: Codable, Equatable, Sendable {
  public let entries: [StateEntry]
  public let nextCursor: StateCursor?

  package init(entries: [StateEntry], nextCursor: StateCursor?) {
    self.entries = entries
    self.nextCursor = nextCursor
  }
}

public enum StateReadError: Error, Codable, Equatable, Sendable {
  case invalidLimit
  case invalidCursor
  case snapshotChanged
  case batchTooLarge
}

extension StateReadError: CodableRPCError {}
