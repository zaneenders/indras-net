import Foundation

package typealias Log = [LogEntry]

extension Log {
  package static let sentinel: [LogEntry] = [LogEntry(term: 0, command: Data(), request: nil, isNoOp: false)]

  var lastLogIndex: LogIndex {
    LogIndex(count - 1)
  }

  var lastLogTerm: Term {
    self[Int(lastLogIndex)].term
  }

  mutating func appendReplicationEntries(prevLogIndex: LogIndex, entries: ArraySlice<LogEntry>) -> Bool {
    for (offset, entry) in entries.enumerated() {
      let index = Int(prevLogIndex + 1) + offset
      if index == count || self[index].term != entry.term {
        replaceSubrange(index..., with: entries.dropFirst(offset))
        return true
      }
    }
    return false
  }
}
