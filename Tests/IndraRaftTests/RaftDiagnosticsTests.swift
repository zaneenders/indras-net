import OrderedCollections
import RaftCore
import Testing
import _NIOFileSystem

@testable import IndraRaft

struct RaftDiagnosticsTests {
  @Test func routineHeartbeatsUpdateCountersAndKeepOnlyLeadershipTransitions() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, path in
      let host = try await RaftHost.open(
        in: path, node: "replica", cluster: "cluster", storeID: "store", mode: .join("origin"),
        beforeSnapshotCommit: nil)
      defer { await host.stop() }

      func heartbeat(term: Term, rpc: UInt64) async throws -> Bool {
        let request = AppendEntries.Args(
          term: term, leaderId: "origin", prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0,
          rpcId: rpc, traceHeaders: [:])
        return try await host.append(request, bodies: []).success
      }

      for rpc: UInt64 in 1...12 {
        #expect(try await heartbeat(term: 4, rpc: rpc))
      }
      #expect(try await !heartbeat(term: 3, rpc: 13))

      let page = try await host.inspectDiagnostics(before: nil)
      #expect(page.term == 4)
      #expect(page.leader == "origin")
      #expect(page.inbound.succeeded == 12)
      #expect(page.inbound.rejected == 1)
      #expect(page.inbound.lastSuccessMillisecondsAgo != nil)
      #expect(page.events.count == 2)
      #expect(page.events.first?.peer == "origin")
      #expect(page.events.first?.message.contains("term 0 → 4") == true)
      #expect(page.events.last?.message == "Replica started as follower")
      #expect(page.olderBefore == nil)
      #expect(try await host.inspectLog(before: nil).entries.isEmpty)
    }
  }

  @Test func historyRetainsOnlyRecentEventsAndUsesStableExclusiveCursors() {
    var diagnostics = RaftDiagnostics()
    let instance = Instance(
      id: "replica", peers: [], role: .follower, currentTerm: 1, votedFor: nil, votes: [:], commitIndex: 0,
      lastApplied: 0, log: .sentinel, logBaseIndex: 0, snapshot: nil, initialMembership: nil,
      timing: .default, rng: SystemRandomNumberGenerator())
    let state = RaftDiagnostics.Leadership(instance)
    for term: UInt64 in 1...260 {
      diagnostics.record("Election", term: term, peer: nil)
    }

    let latest = diagnostics.page(before: nil, state: state)
    #expect(latest.discarded == 4)
    #expect(latest.events.map(\.sequence) == Array((253...260).reversed()))
    #expect(latest.olderBefore == 253)
    let older = diagnostics.page(before: latest.olderBefore, state: state)
    #expect(older.events.map(\.sequence) == Array((245...252).reversed()))

    diagnostics.record("Elected", term: 261, peer: nil)
    #expect(diagnostics.page(before: latest.before, state: state).events == latest.events)
    let oldest = diagnostics.page(before: 8, state: state)
    #expect(oldest.events.map(\.sequence) == [7, 6])
    #expect(oldest.olderBefore == nil)
  }
}
