import Foundation
import OrderedCollections
import RaftCore
import Testing

struct ClientSubmissionTests {
  @Test func followerRedirectsToTheLastKnownLeader() {
    var follower = RaftFixture.follower(membership: RaftFixture.threeVoters, term: 1, entries: [], commitIndex: 0)
    let request = ClientSubmit.Args(requestId: 1, command: Data([1]), traceHeaders: [:])
    let initial = follower.persistentState
    let noLeader = follower.receiveClientSubmit("client", request)
    #expect(
      noLeader == [
        .sendClientSubmitReply(
          to: "client", reply: .init(requestId: 1, status: .notLeader, leaderId: nil, logIndex: 0, result: nil))
      ])
    _ = follower.receiveAppendEntries(
      "b",
      .init(
        term: 1, leaderId: "b", prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0, rpcId: 0,
        traceHeaders: [:]))
    let knownLeader = follower.receiveClientSubmit("client", request)
    #expect(
      knownLeader == [
        .sendClientSubmitReply(
          to: "client", reply: .init(requestId: 1, status: .notLeader, leaderId: "b", logIndex: 0, result: nil))
      ])
    #expect(follower.persistentState == initial)
  }

  @Test func retriesReuseThePendingAndAppliedIndexForTheSameClient() throws {
    var leader = RaftFixture.follower(membership: RaftFixture.threeVoters, term: 0, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&leader)
    let request = ClientSubmit.Args(requestId: 7, command: Data([1]), traceHeaders: [:])
    let registered = ClientSubmit.Args.Action.clientWriteAppended(logIndex: 1, requestId: 7, client: "first")
    let first = leader.receiveClientSubmit("first", request)
    #expect(Array(first.prefix(2)) == [.persist, registered])
    let pending = leader.persistentState
    let pendingRetry = leader.receiveClientSubmit("first", request)
    #expect(pendingRetry.first == registered)
    #expect(leader.persistentState == pending)
    #expect(leader.commitIndex == 0)

    let replication = try RaftFixture.replicationProbe(to: "b", from: &leader)
    _ = RaftFixture.acknowledge(replication, from: "b", on: &leader)
    #expect(leader.lastApplied == 1)
    let committed = leader.persistentState
    let appliedRetry = leader.receiveClientSubmit("first", request)
    #expect(
      appliedRetry == [
        .sendClientSubmitReply(
          to: "first", reply: .init(requestId: 7, status: .ok, leaderId: nil, logIndex: 1, result: nil))
      ])
    #expect(leader.persistentState == committed)

    let otherClient = leader.receiveClientSubmit("second", request)
    #expect(
      Array(otherClient.prefix(2)) == [.persist, .clientWriteAppended(logIndex: 2, requestId: 7, client: "second")])
    #expect(leader.entry(at: 1)?.request == RequestIdentity(client: "first", requestId: 7))
    #expect(leader.entry(at: 2)?.request == RequestIdentity(client: "second", requestId: 7))
  }

  @Test func acceptsOpaqueCommandsIndependentlyOfTransportSize() throws {
    var leader = RaftFixture.follower(membership: RaftFixture.threeVoters, term: 0, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&leader)
    let request = ClientSubmit.Args(
      requestId: 1, command: Data(repeating: 1, count: 2 * 1_024 * 1_024), traceHeaders: [:])
    let accepted = leader.receiveClientSubmit("client", request)
    #expect(
      Array(accepted.prefix(2)) == [.persist, .clientWriteAppended(logIndex: 1, requestId: 1, client: "client")])
    #expect(leader.entry(at: 1)?.command == request.command)
    #expect(leader.commitIndex == 0)
    try leader.persistentState.validate(previouslyValidatedSnapshot: nil)
  }

  @Test(arguments: [false, true])
  func retryUsesTheSnapshotReceiptAfterCompaction(restart: Bool) throws {
    let membership = ClusterMembership(voters: ["a"], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
    var leader = RaftFixture.follower(membership: membership, term: 0, entries: [], commitIndex: 0)
    _ = leader.onTimerTick()
    let request = ClientSubmit.Args(requestId: 7, command: Data([1]), traceHeaders: [:])
    _ = leader.receiveClientSubmit("client", request)
    try #require(leader.lastApplied == 1)

    let result = Data([42])
    let receipt = AppliedRequest(identity: .init(client: "client", requestId: 7), index: 1, result: result)
    leader.recordSnapshot(
      .init(
        lastIncludedIndex: 1, lastIncludedTerm: leader.currentTerm, applicationState: Data([1]),
        requests: [receipt], membership: membership))
    leader.compactLog()
    if restart {
      leader = RaftFixture.restore(id: "a", state: leader.persistentState, lastApplied: 1)
      _ = leader.onTimerTick()
    }

    let beforeRetry = leader.persistentState
    #expect(
      leader.receiveClientSubmit("client", request) == [
        .sendClientSubmitReply(
          to: "client", reply: .init(requestId: 7, status: .ok, leaderId: nil, logIndex: 1, result: result))
      ])
    #expect(leader.persistentState == beforeRetry)

    let next = leader.receiveClientSubmit("other", request)
    #expect(next.contains(.clientWriteAppended(logIndex: 2, requestId: 7, client: "other")))
    #expect(leader.lastApplied == 2)
  }
}
