import Foundation
import OrderedCollections
import RaftCore
import Testing

struct MembershipTests {
  @Test(arguments: ["b", "c", "d"])
  func leaderInJointConsensusRequiresRecentResponsesFromBothQuorums(responding: PeerId) throws {
    let initial = ClusterMembership(
      voters: ["a", "b", "c"], oldVoters: nil, readers: ["d"], retiredVoters: [], operation: nil)
    let joint = ClusterMembership(
      voters: ["a", "c", "d"], oldVoters: initial.voters, readers: [], retiredVoters: [], operation: nil)
    let entry = LogEntry(term: 1, membership: joint)
    var leader = RaftFixture.follower(membership: initial, term: 1, entries: [entry], commitIndex: 0)
    _ = leader.onTimerTick()
    let vote = RequestVote.Args(term: 2, candidateId: "a", lastLogIndex: 1, lastLogTerm: 1)
    _ = leader.receiveRequestVoteReply("c", vote, .init(granted: true, term: 2))
    try #require(leader.role == .leader)

    leader.elapse(.milliseconds(100))
    let sent = try RaftFixture.replicationProbe(to: responding, from: &leader)
    let reply = AppendEntries.Reply(term: sent.term, success: false, rpcId: sent.rpcId, compactedPrefix: nil)
    _ = leader.receiveAppendEntriesReply(responding, sent, reply)
    let window = Duration.milliseconds(leader.timing.electionTimeoutRange.upperBound)
    leader.elapse(window - .milliseconds(100))
    _ = leader.onTimerTick()

    #expect(leader.membership == joint)
    #expect(leader.commitIndex == 0)
    #expect(leader.role == (responding == "c" ? .leader : .follower))
  }

  @Test(arguments: ["b", "d"])
  func jointElectionRequiresVotesFromBothConfigurations(firstVote: PeerId) throws {
    let initial = ClusterMembership(
      voters: ["a", "b", "c"], oldVoters: nil, readers: ["d", "e"], retiredVoters: [], operation: nil)
    let joint = ClusterMembership(
      voters: ["c", "d", "e"], oldVoters: ["a", "b", "c"], readers: [], retiredVoters: [], operation: nil)
    let state = PersistentState(
      currentTerm: 1, votedFor: nil, log: .sentinel + [LogEntry(term: 1, membership: joint)], commitIndex: 0,
      logBaseIndex: 0, snapshot: nil, initialMembership: initial)
    var candidate = RaftFixture.restore(id: "c", state: state, lastApplied: 0)
    let directives = candidate.onTimerTick()
    try #require(directives.first == .persist)
    let request = RequestVote.Args(term: 2, candidateId: "c", lastLogIndex: 1, lastLogTerm: 1)
    for peer in ["a", "b", "d", "e"] {
      #expect(directives.contains(.requestVote(to: peer, args: request)))
    }
    #expect(candidate.role == .candidate)
    let granted = RequestVote.Reply(granted: true, term: 2)
    let oneMajority = candidate.receiveRequestVoteReply(firstVote, request, granted)
    #expect(oneMajority.isEmpty)
    #expect(candidate.role == .candidate)
    let secondVote = firstVote == "b" ? "d" : "b"
    _ = candidate.receiveRequestVoteReply(secondVote, request, granted)
    #expect(candidate.role == .leader)
    #expect(candidate.commitIndex == 0)
  }

  @Test func overwritingAnUncommittedConfigurationRestoresThePriorVoters() throws {
    let stable = ClusterMembership(
      voters: ["a", "b", "c"], oldVoters: nil, readers: ["d"], retiredVoters: [], operation: nil)
    let joint = ClusterMembership(
      voters: ["a", "b", "d"], oldVoters: ["a", "b", "c"], readers: [], retiredVoters: [], operation: nil)
    var follower = RaftFixture.follower(
      membership: stable, term: 1, entries: [LogEntry(term: 1, membership: joint)], commitIndex: 0)
    try #require(follower.membership == joint)
    let replacement = LogEntry(term: 2, command: Data([1]), request: nil, isNoOp: false)
    let append = AppendEntries.Args(
      term: 2, leaderId: "b", prevLogIndex: 0, prevLogTerm: 0, entries: [replacement], leaderCommit: 1, rpcId: 0,
      traceHeaders: [:])
    let effects = follower.receiveAppendEntries("b", append)
    #expect(effects.first == .persist)
    #expect(follower.membership == stable)
    #expect(follower.committedMembership == stable)
    #expect(follower.entry(at: 1) == replacement)
    let campaign = follower.onTimerTick()
    let vote = RequestVote.Args(term: 3, candidateId: "a", lastLogIndex: 1, lastLogTerm: 2)
    #expect(
      campaign == [
        .persist, .requestVote(to: "b", args: vote), .requestVote(to: "c", args: vote),
        .scheduleNext(delay: .milliseconds(150))
      ])
  }

  @Test func readerDoesNotCampaignWhenItsElectionTimerExpires() {
    let membership = ClusterMembership(
      voters: ["a", "b", "c"], oldVoters: nil, readers: ["reader"], retiredVoters: [], operation: nil)
    let initial = PersistentState(
      currentTerm: 1, votedFor: nil, log: .sentinel, commitIndex: 0, logBaseIndex: 0, snapshot: nil,
      initialMembership: membership)
    var reader = RaftFixture.restore(id: "reader", state: initial, lastApplied: 0)
    let directives = reader.onTimerTick()
    #expect(directives == [.scheduleNext(delay: .milliseconds(150))])
    #expect(reader.role == .follower)
    #expect(reader.persistentState == initial)
  }

  @Test func growsFromThreeToFourToFiveWithSeparateRequests() throws {
    var leader = RaftFixture.follower(membership: RaftFixture.threeVoters, term: 0, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&leader)
    for learner in ["d", "e"] {
      let old = leader.membership.voters
      let intent = RaftFixture.intent(from: old, to: old.union([learner]))
      _ = try leader.beginMembershipChange(intent, readers: [])
      #expect(leader.membership.operation == .catchingUp(intent))
      for peer in old where peer != leader.id {
        try acknowledge(peer, on: &leader)
      }
      #expect(try leader.advanceMembershipChange(observedAt: 0).isEmpty)
      try acknowledge(learner, on: &leader)
      _ = try leader.advanceMembershipChange(observedAt: 0)
      #expect(leader.membership.operation == .joint(intent))
      for _ in 0..<2 {
        for peer in old.union([learner]) where peer != leader.id {
          try acknowledge(peer, on: &leader)
        }
      }
      #expect(leader.committedMembership.voters == intent.targetVoters)
      #expect(leader.committedMembership.operation == .completed(intent))
      try leader.persistentState.validate(node: leader.id, previouslyValidatedSnapshot: nil)
    }
  }

  @Test func pendingCatchUpResumesFromSnapshotOnAnotherLeader() throws {
    var first = RaftFixture.follower(membership: RaftFixture.threeVoters, term: 0, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&first)
    let intent = RaftFixture.intent(from: first.membership.voters, to: ["a", "b", "d"])
    _ = try first.beginMembershipChange(intent, readers: [])
    try acknowledge("b", on: &first)
    first.recordSnapshot(
      RaftSnapshot(
        lastIncludedIndex: first.commitIndex, lastIncludedTerm: first.currentTerm,
        applicationState: Data(), requests: [], membership: first.committedMembership))
    first.compactLog()
    var second = RaftFixture.restore(id: "c", state: first.persistentState, lastApplied: first.commitIndex)
    _ = try RaftFixture.elect(&second)
    #expect(try second.advanceMembershipChange(observedAt: 0).isEmpty)
    try acknowledge("d", on: &second)
    _ = try second.advanceMembershipChange(observedAt: 0)
    #expect(second.membership.operation == .joint(intent))
    // A leader elected under the surviving joint configuration must preserve the request through finalization.
    var third = RaftFixture.restore(id: "a", state: second.persistentState, lastApplied: second.commitIndex)
    _ = try RaftFixture.elect(&third)
    try acknowledge("b", on: &third)
    try acknowledge("d", on: &third)
    #expect(third.committedMembership.operation == .completed(intent))
    try third.persistentState.validate(node: third.id, previouslyValidatedSnapshot: nil)
  }

  @Test func catchUpDeadlineReleasesMembershipAndLearnerCanBeDropped() throws {
    let initial = ClusterMembership(voters: ["a"], oldVoters: nil, readers: [], retiredVoters: [], operation: nil)
    var leader = RaftFixture.follower(membership: initial, term: 0, entries: [], commitIndex: 0)
    _ = leader.onTimerTick()
    let intent = RaftFixture.intent(from: ["a"], to: ["a", "d"])
    _ = try leader.beginMembershipChange(intent, readers: [])
    _ = try leader.advanceMembershipChange(observedAt: intent.catchUpDeadline)
    #expect(leader.committedMembership.operation == .timedOut(intent))
    #expect(leader.committedMembership.readers == ["d"])
    let drop = RaftFixture.intent(from: ["a"], to: ["a"])
    _ = try leader.beginMembershipChange(drop, readers: [])
    #expect(leader.committedMembership.operation == .completed(drop))
    #expect(leader.committedMembership.readers.isEmpty)
    try leader.persistentState.validate(node: leader.id, previouslyValidatedSnapshot: nil)
  }

  private func acknowledge(_ peer: PeerId, on leader: inout Instance) throws {
    let probe = try RaftFixture.replicationProbe(to: peer, from: &leader)
    _ = RaftFixture.acknowledge(probe, from: peer, on: &leader)
  }

  @Test func caughtUpReaderReplacesAnUnavailableVoterWithoutGrowingTheVoterSet() throws {
    let initial = RaftFixture.threeVoters
    var leader = RaftFixture.follower(membership: initial, term: 0, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&leader)
    let intent = RaftFixture.intent(from: initial.voters, to: ["a", "b", "d"])
    _ = try leader.beginMembershipChange(intent, readers: [])

    let admission = try RaftFixture.replicationProbe(to: "b", from: &leader)
    _ = RaftFixture.acknowledge(admission, from: "b", on: &leader)
    let catchUp = try RaftFixture.replicationProbe(to: "d", from: &leader)
    _ = RaftFixture.acknowledge(catchUp, from: "d", on: &leader)
    #expect(leader.committedMembership.readers == ["d"])

    _ = try leader.advanceMembershipChange(observedAt: 0)

    #expect(leader.membership.oldVoters == initial.voters)
    #expect(leader.membership.voters == ["a", "b", "d"])
    let joint = try RaftFixture.replicationProbe(to: "b", from: &leader)
    _ = RaftFixture.acknowledge(joint, from: "b", on: &leader)
    let final = try RaftFixture.replicationProbe(to: "d", from: &leader)
    _ = RaftFixture.acknowledge(final, from: "d", on: &leader)

    #expect(
      leader.committedMembership
        == ClusterMembership(
          voters: ["a", "b", "d"], oldVoters: nil, readers: [], retiredVoters: ["c"], operation: .completed(intent)))
    #expect(leader.peers == ["b", "d"])
  }

  @Test(arguments: [false, true])
  func jointChangeRequiresBothMajoritiesAndRemovedLeaderStepsDownAfterFinalCommit(oldMajorityFirst: Bool) throws {
    let initial = ClusterMembership(
      voters: ["a", "b", "c"], oldVoters: nil, readers: ["d", "e"], retiredVoters: [], operation: nil)
    var leader = RaftFixture.follower(membership: initial, term: 0, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&leader)
    let barrier = leader.proposeReadBarrier()
    #expect(barrier.first == .persist)

    for reader in ["d", "e"] {
      let probe = try RaftFixture.replicationProbe(to: reader, from: &leader)
      _ = RaftFixture.acknowledge(probe, from: reader, on: &leader)
    }
    #expect(leader.commitIndex == 0)
    let voterProbe = try RaftFixture.replicationProbe(to: "b", from: &leader)
    _ = RaftFixture.acknowledge(voterProbe, from: "b", on: &leader)
    #expect(leader.commitIndex == 1)

    let intent = RaftFixture.intent(from: initial.voters, to: ["c", "d", "e"])
    let change = try leader.beginMembershipChange(intent, readers: [])
    #expect(change.first == .persist)
    #expect(
      leader.membership
        == ClusterMembership(
          voters: ["c", "d", "e"], oldVoters: ["a", "b", "c"], readers: [], retiredVoters: [], operation: .joint(intent)
        ))
    #expect(leader.committedMembership == initial)
    #expect(throws: MembershipChangeError.changeInProgress) { try leader.beginMembershipChange(intent, readers: []) }
    let oldMajorityAcknowledgements = ["b"]
    let newMajorityAcknowledgements = ["d", "e"]
    for voter in oldMajorityFirst ? oldMajorityAcknowledgements : newMajorityAcknowledgements {
      let probe = try RaftFixture.replicationProbe(to: voter, from: &leader)
      _ = RaftFixture.acknowledge(probe, from: voter, on: &leader)
    }
    #expect(leader.commitIndex == 1)
    #expect(leader.lastLogIndex == 2)

    for voter in oldMajorityFirst ? newMajorityAcknowledgements : oldMajorityAcknowledgements {
      let probe = try RaftFixture.replicationProbe(to: voter, from: &leader)
      _ = RaftFixture.acknowledge(probe, from: voter, on: &leader)
    }
    #expect(leader.commitIndex == 2)
    #expect(leader.committedMembership.isJoint)
    #expect(leader.lastLogIndex == 3)
    let final = ClusterMembership(
      voters: ["c", "d", "e"], oldVoters: nil, readers: [], retiredVoters: ["a", "b"], operation: .completed(intent))
    #expect(leader.membership == final)
    #expect(leader.role == .leader)

    let firstFinalProbe = try RaftFixture.replicationProbe(to: "d", from: &leader)
    _ = RaftFixture.acknowledge(firstFinalProbe, from: "d", on: &leader)
    #expect(leader.commitIndex == 2)
    #expect(leader.role == .leader)

    let secondFinalProbe = try RaftFixture.replicationProbe(to: "e", from: &leader)
    _ = RaftFixture.acknowledge(secondFinalProbe, from: "e", on: &leader)
    #expect(leader.commitIndex == 3)
    #expect(leader.committedMembership == final)
    #expect(leader.role == .follower)
    #expect(leader.leaderId == nil)
  }
}
