import Foundation
import OrderedCollections
import RaftCore
import Testing

struct ConsensusTests {
  enum QuorumResponse: CaseIterable, Sendable {
    case voter, reader, wrongRPC, staleTerm
  }

  @Test(arguments: QuorumResponse.allCases)
  func leaderRequiresRecentCorrelatedResponsesFromVoters(response: QuorumResponse) throws {
    let membership = ClusterMembership(
      voters: ["a", "b", "c"], oldVoters: nil, readers: ["reader"], retiredVoters: [], operation: nil)
    var leader = RaftFixture.follower(membership: membership, term: 1, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&leader)
    _ = leader.proposeReadBarrier()
    let peer = response == .reader ? "reader" : "b"
    leader.elapse(.milliseconds(100))
    let sent = try RaftFixture.replicationProbe(to: peer, from: &leader).withRPCId(42, traceHeaders: [:])
    let reply = AppendEntries.Reply(
      term: response == .staleTerm ? sent.term - 1 : sent.term,
      success: response == .wrongRPC || response == .staleTerm, rpcId: response == .wrongRPC ? 41 : sent.rpcId,
      compactedPrefix: nil)
    _ = leader.receiveAppendEntriesReply(peer, sent, reply)
    #expect(leader.commitIndex == 0)

    let window = Duration.milliseconds(leader.timing.electionTimeoutRange.upperBound)
    leader.elapse(window - .milliseconds(100))
    _ = leader.onTimerTick()
    #expect(leader.role == (response == .voter ? .leader : .follower))

    leader.elapse(.milliseconds(100))
    if response == .voter { _ = leader.onTimerTick() }
    #expect(leader.role == .follower)
    #expect(leader.currentTerm == sent.term)
    #expect(leader.votedFor == "a")
  }

  @Test func readRequiresACorrelatedVoterReplyToAnRPCAfterItsCutoff() throws {
    let membership = ClusterMembership(
      voters: ["a", "b", "c"], oldVoters: nil, readers: ["learner"], retiredVoters: [], operation: nil)
    var leader = RaftFixture.follower(membership: membership, term: 0, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&leader)
    let old = leader.makeAppendEntries(for: "b").withRPCId(10, traceHeaders: [:])
    _ = RaftFixture.acknowledge(old, from: "b", on: &leader)
    let cutoff = old.rpcId
    #expect(!leader.hasReadQuorum(after: cutoff))
    let learner = leader.makeAppendEntries(for: "learner").withRPCId(11, traceHeaders: [:])
    _ = RaftFixture.acknowledge(learner, from: "learner", on: &leader)
    #expect(!leader.hasReadQuorum(after: cutoff))
    let fresh = leader.makeAppendEntries(for: "b").withRPCId(12, traceHeaders: [:])
    _ = leader.receiveAppendEntriesReply(
      "b", fresh,
      .init(term: fresh.term, success: true, rpcId: old.rpcId, compactedPrefix: nil))
    #expect(!leader.hasReadQuorum(after: cutoff))
    _ = RaftFixture.acknowledge(fresh, from: "b", on: &leader)
    #expect(leader.hasReadQuorum(after: cutoff))
    #expect(!leader.hasReadQuorum(after: fresh.rpcId))
  }

  @Test func quorumReadKeepsItsConfigurationThroughCompaction() throws {
    let initial = ClusterMembership(
      voters: ["a", "b", "c"], oldVoters: nil, readers: ["learner"], retiredVoters: [], operation: nil)
    var leader = RaftFixture.follower(membership: initial, term: 0, entries: [], commitIndex: 0)
    _ = try RaftFixture.elect(&leader)
    _ = try leader.beginMembershipChange(RaftFixture.intent(from: initial.voters, to: initial.voters), readers: [])
    _ = RaftFixture.acknowledge(leader.makeAppendEntries(for: "b"), from: "b", on: &leader)
    let configurationIndex = leader.membershipIndex
    _ = leader.proposeReadBarrier()
    let barrier = leader.makeAppendEntries(for: "b").withRPCId(10, traceHeaders: [:])
    _ = RaftFixture.acknowledge(barrier, from: "b", on: &leader)
    let read = leader.makeAppendEntries(for: "b").withRPCId(11, traceHeaders: [:])
    try #require(read.entries.isEmpty && leader.lastApplied > configurationIndex)

    leader.recordSnapshot(
      RaftSnapshot(
        lastIncludedIndex: leader.lastApplied, lastIncludedTerm: leader.currentTerm,
        applicationState: Data(), requests: [], membership: leader.committedMembership))
    leader.compactLog()
    #expect(leader.logBaseIndex > configurationIndex)
    #expect(!leader.hasReadQuorum(after: barrier.rpcId))
    _ = RaftFixture.acknowledge(read, from: "b", on: &leader)
    #expect(leader.membershipIndex == configurationIndex)
    #expect(leader.hasReadQuorum(after: barrier.rpcId))

    let next = RaftFixture.intent(from: initial.voters, to: ["a", "b"])
    _ = try leader.beginMembershipChange(next, readers: [])
    #expect(leader.membershipIndex > configurationIndex)
  }

  @Test func aReplyToAnEarlierCampaignCannotElectTheCurrentCandidate() {
    var candidate = RaftFixture.follower(membership: RaftFixture.threeVoters, term: 0, entries: [], commitIndex: 0)
    _ = candidate.onTimerTick()
    let old = RequestVote.Args(term: 1, candidateId: "a", lastLogIndex: 0, lastLogTerm: 0)
    _ = candidate.onTimerTick()
    let current = RequestVote.Args(term: 2, candidateId: "a", lastLogIndex: 0, lastLogTerm: 0)
    let granted = RequestVote.Reply(granted: true, term: 2)
    let delayed = candidate.receiveRequestVoteReply("b", old, granted)
    #expect(delayed.isEmpty)
    #expect(candidate.role == .candidate)
    #expect(candidate.votes == ["a": true])

    _ = candidate.receiveRequestVoteReply("b", current, granted)
    #expect(candidate.role == .leader)
    #expect(candidate.currentTerm == 2)
  }

  @Test func electsWithDistinctCurrentTermVotesFromVoters() {
    let membership = ClusterMembership(
      voters: ["a", "b", "c", "d", "e"], oldVoters: nil, readers: ["reader"], retiredVoters: [], operation: nil)
    var candidate = RaftFixture.follower(membership: membership, term: 0, entries: [], commitIndex: 0)
    let vote = RequestVote.Args(term: 1, candidateId: "a", lastLogIndex: 0, lastLogTerm: 0)
    #expect(
      candidate.onTimerTick() == [
        .persist,
        .requestVote(to: "b", args: vote), .requestVote(to: "c", args: vote),
        .requestVote(to: "d", args: vote), .requestVote(to: "e", args: vote),
        .scheduleNext(delay: .milliseconds(150))
      ])
    #expect(candidate.votedFor == "a")

    let granted = RequestVote.Reply(granted: true, term: 1)
    #expect(candidate.receiveRequestVoteReply("c", vote, .init(granted: true, term: 0)).isEmpty)
    #expect(candidate.receiveRequestVoteReply("reader", vote, granted).isEmpty)
    #expect(candidate.receiveRequestVoteReply("b", vote, granted).isEmpty)
    #expect(candidate.receiveRequestVoteReply("b", vote, granted).isEmpty)
    #expect(candidate.role == .candidate)

    let elected = candidate.receiveRequestVoteReply("c", vote, granted)
    #expect(candidate.role == .leader)
    #expect(candidate.leaderId == "a")
    #expect(elected.last == .scheduleNext(delay: .milliseconds(50)))

    #expect(
      candidate.receiveRequestVoteReply("d", vote, .init(granted: false, term: 2)) == [
        .persist, .scheduleNext(delay: .milliseconds(150))
      ])
    #expect(candidate.role == .follower)
    #expect(candidate.currentTerm == 2)
    #expect(candidate.votedFor == nil)
    #expect(candidate.leaderId == nil)
  }

  @Test func protectsRecentLeaderThenChecksLogFreshnessAndPriorVote() {
    let entry = LogEntry(term: 2, command: Data([1]), request: nil, isNoOp: false)
    var follower = RaftFixture.follower(membership: RaftFixture.threeVoters, term: 2, entries: [entry], commitIndex: 0)
    let heartbeat = AppendEntries.Args(
      term: 2, leaderId: "b", prevLogIndex: 1, prevLogTerm: 2, entries: [],
      leaderCommit: 0, rpcId: 0, traceHeaders: [:])
    #expect(
      follower.receiveAppendEntries("b", heartbeat) == [
        .sendAppendEntriesReply(to: "b", term: 2, success: true, compactedPrefix: nil),
        .scheduleNext(delay: .milliseconds(150))
      ])

    let olderLog = RequestVote.Args(term: 3, candidateId: "c", lastLogIndex: 2, lastLogTerm: 1)
    follower.elapse(.milliseconds(149))
    #expect(follower.receiveRequestVote("c", olderLog) == [.sendRequestVoteReply(to: "c", term: 2, voteGranted: false)])
    #expect(follower.leaderId == "b")

    follower.elapse(.milliseconds(1))
    #expect(
      follower.receiveRequestVote("c", olderLog) == [
        .persist, .sendRequestVoteReply(to: "c", term: 3, voteGranted: false)
      ])
    #expect(follower.votedFor == nil)
    let upToDate = RequestVote.Args(term: 3, candidateId: "c", lastLogIndex: 1, lastLogTerm: 2)
    #expect(
      follower.receiveRequestVote("c", upToDate) == [
        .persist, .sendRequestVoteReply(to: "c", term: 3, voteGranted: true), .scheduleNext(delay: .milliseconds(150))
      ])
    let competing = RequestVote.Args(term: 3, candidateId: "b", lastLogIndex: 1, lastLogTerm: 2)
    #expect(
      follower.receiveRequestVote("b", competing) == [.sendRequestVoteReply(to: "b", term: 3, voteGranted: false)])
    #expect(follower.votedFor == "c")
  }

  @Test func commitsInheritedEntriesAfterReplicatingAnEntryFromTheCurrentTerm() throws {
    let inherited = LogEntry(term: 1, command: Data([1]), request: nil, isNoOp: false)
    var leader = RaftFixture.follower(
      membership: RaftFixture.threeVoters, term: 1, entries: [inherited], commitIndex: 0)
    let elected = try RaftFixture.elect(&leader)
    #expect(elected.first == .persist)
    let barrier = try #require(leader.entry(at: 2))
    #expect(barrier.term == 2)
    #expect(barrier.isNoOp)
    let sent = try RaftFixture.replicationProbe(to: "b", from: &leader)
    #expect(sent.prevLogIndex == 1)
    #expect(sent.entries == [barrier])

    let rejected = AppendEntries.Reply(term: 2, success: false, rpcId: sent.rpcId, compactedPrefix: nil)
    _ = leader.receiveAppendEntriesReply("b", sent, rejected)
    let offered = try RaftFixture.replicationProbe(to: "b", from: &leader)
    #expect(offered.entries == [inherited, barrier])
    let prefixOnly = offered.prefix(1)
    #expect(prefixOnly.prevLogIndex == 0)
    #expect(prefixOnly.entries == [inherited])
    let retry = RaftFixture.acknowledge(prefixOnly, from: "b", on: &leader)
    #expect(retry == [.sendAppendEntry(to: "b", args: sent)])
    #expect(leader.commitIndex == 0)
    #expect(leader.lastApplied == 0)

    let committed = RaftFixture.acknowledge(sent, from: "b", on: &leader)
    #expect(
      Array(committed.prefix(3)) == [
        .persist, .apply(entry: inherited, atIndex: 1), .apply(entry: barrier, atIndex: 2)
      ])
    #expect(leader.commitIndex == 2)
    #expect(leader.lastApplied == 2)
    #expect(leader.receiveAppendEntriesReply("b", prefixOnly, rejected).isEmpty)
  }

  @Test func replayedAppendPersistsOnlyWhenTheTermOrCommitIndexAdvances() {
    let entry = LogEntry(term: 1, command: Data([1]), request: nil, isNoOp: false)
    var follower = RaftFixture.follower(membership: RaftFixture.threeVoters, term: 1, entries: [], commitIndex: 0)
    func request(term: Term, commit: LogIndex) -> AppendEntries.Args {
      AppendEntries.Args(
        term: term, leaderId: "b", prevLogIndex: 0, prevLogTerm: 0, entries: [entry],
        leaderCommit: commit, rpcId: 0, traceHeaders: [:])
    }
    let append = request(term: 1, commit: 0)
    #expect(follower.receiveAppendEntries("b", append).first == .persist)
    let durable = follower.persistentState
    #expect(
      follower.receiveAppendEntries("b", append) == [
        .sendAppendEntriesReply(to: "b", term: 1, success: true, compactedPrefix: nil),
        .scheduleNext(delay: .milliseconds(150))
      ])
    #expect(follower.persistentState == durable)
    #expect(follower.receiveAppendEntries("b", request(term: 2, commit: 0)).first == .persist)
    #expect(follower.currentTerm == 2)
    let committed = follower.receiveAppendEntries("b", request(term: 2, commit: 1))
    #expect(Array(committed.prefix(2)) == [.persist, .apply(entry: entry, atIndex: 1)])
    #expect(follower.commitIndex == 1)
  }

  @Test func boundsFollowerCommitAndReplacesAConflictingSuffix() {
    let committed = LogEntry(term: 1, command: Data([1]), request: nil, isNoOp: false)
    let divergent = LogEntry(term: 1, command: Data([2]), request: nil, isNoOp: false)
    var follower = RaftFixture.follower(
      membership: RaftFixture.threeVoters, term: 2, entries: [committed, divergent, divergent], commitIndex: 1)
    let heartbeat = AppendEntries.Args(
      term: 2, leaderId: "b", prevLogIndex: 1, prevLogTerm: 1, entries: [],
      leaderCommit: 3, rpcId: 0, traceHeaders: [:])
    #expect(
      follower.receiveAppendEntries("b", heartbeat) == [
        .sendAppendEntriesReply(to: "b", term: 2, success: true, compactedPrefix: nil),
        .scheduleNext(delay: .milliseconds(150))
      ])
    #expect(follower.commitIndex == 1)
    #expect(follower.lastApplied == 1)

    let replacement = LogEntry(term: 3, command: Data([3]), request: nil, isNoOp: false)
    let wrongPrefix = AppendEntries.Args(
      term: 3, leaderId: "b", prevLogIndex: 1, prevLogTerm: 2, entries: [replacement],
      leaderCommit: 2, rpcId: 0, traceHeaders: [:])
    #expect(
      follower.receiveAppendEntries("b", wrongPrefix) == [
        .persist, .sendAppendEntriesReply(to: "b", term: 3, success: false, compactedPrefix: nil),
        .scheduleNext(delay: .milliseconds(150))
      ])
    #expect(follower.log == .sentinel + [committed, divergent, divergent])

    let repair = AppendEntries.Args(
      term: 3, leaderId: "b", prevLogIndex: 1, prevLogTerm: 1, entries: [replacement],
      leaderCommit: 2, rpcId: 0, traceHeaders: [:])
    #expect(
      follower.receiveAppendEntries("b", repair) == [
        .persist, .apply(entry: replacement, atIndex: 2),
        .sendAppendEntriesReply(to: "b", term: 3, success: true, compactedPrefix: nil),
        .scheduleNext(delay: .milliseconds(150))
      ])
    #expect(follower.log == .sentinel + [committed, replacement])
    #expect(follower.commitIndex == 2)
    #expect(follower.lastApplied == 2)
    #expect(
      follower.receiveAppendEntries("b", heartbeat) == [
        .sendAppendEntriesReply(to: "b", term: 3, success: false, compactedPrefix: nil)
      ])
  }

  @Test(arguments: [false, true])
  func aCompactedPrefixHintSkipsBacktrackingOnlyWhenItsTermMatches(matchesTerm: Bool) throws {
    let entry = LogEntry(term: 1, command: Data([1]), request: nil, isNoOp: false)
    var leader = RaftFixture.follower(
      membership: RaftFixture.threeVoters, term: 1, entries: [entry, entry, entry], commitIndex: 3)
    _ = try RaftFixture.elect(&leader)
    let rejected = AppendEntries.Reply(term: 2, success: false, rpcId: 0, compactedPrefix: nil)
    let initialProbeIndices: [LogIndex] = [3, 2]
    for index in initialProbeIndices {
      let sent = try RaftFixture.replicationProbe(to: "b", from: &leader)
      try #require(sent.prevLogIndex == index)
      _ = leader.receiveAppendEntriesReply("b", sent, rejected)
    }
    let belowBoundary = try RaftFixture.replicationProbe(to: "b", from: &leader)
    try #require(belowBoundary.prevLogIndex == 1)
    let hint = AppendEntries.Reply(
      term: 2, success: false, rpcId: 0, compactedPrefix: .init(index: 2, term: matchesTerm ? 1 : 2))
    let retry = leader.receiveAppendEntriesReply("b", belowBoundary, hint)
    let newProbe = try RaftFixture.replicationProbe(to: "b", from: &leader)
    #expect(retry == [.sendAppendEntry(to: "b", args: newProbe)])
    #expect(newProbe.prevLogIndex == (matchesTerm ? 2 : 0))
    #expect(leader.commitIndex == 3)
  }
}
