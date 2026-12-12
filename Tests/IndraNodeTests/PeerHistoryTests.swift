import Foundation
import NIOCore
import Networking
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraRuntime

@Suite(.timeLimit(.minutes(1)))
struct PeerHistoryTests {
  @Test func retirementReachesOfflinePeersThroughAnotherDaemonAndSurvivesRestart() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let origin = makeConfiguration(name: "origin", seeds: [])
    var relay = makeConfiguration(name: "relay", seeds: [])
    relay.storeID = origin.storeID
    var returning = makeConfiguration(name: "returning", seeds: [])
    returning.storeID = origin.storeID
    let old = historyIdentity(id: UUID(), port: 1)
    let relayPath = root.appending("relay.json").string
    let returningPath = root.appending("returning.json").string
    let originPath = root.appending("origin.json").string
    var originHistory = PeerHistory(nodeID: origin.id, cluster: origin.cluster)
    originHistory.record(old, at: .now)
    try await originHistory.save(path: originPath)
    var returningHistory = PeerHistory(nodeID: returning.id, cluster: returning.cluster)
    returningHistory.record(old, at: .now)
    try await returningHistory.save(path: returningPath)
    try await withPeerHistoryRuntime(configuration: relay, historyPath: relayPath) { bridge in
      try await withPeerHistoryRuntime(configuration: origin, historyPath: originPath) { source in
        try await historyEventually { await source.status().discoveryErrors[old.address.description] != nil }
        try await source.retire([old.id])
        _ = try await bridge.ping(source.identity.address.description)
        #expect(await bridge.status().retiredIDs == [old.id])
      }
    }
    try await withPeerHistoryRuntime(configuration: returning, historyPath: returningPath) { [relay] client in
      try await withPeerHistoryRuntime(configuration: relay, historyPath: relayPath) { bridge in
        _ = try await client.ping(bridge.identity.address.description)
        #expect(await client.status().retiredIDs == [old.id])
        #expect(await client.status().discoveryErrors[old.address.description] == nil)
      }
    }
    let saved = try await PeerHistory.load(path: returningPath, nodeID: returning.id, cluster: returning.cluster)
    #expect(saved.isRetired(old.id))
    #expect(!saved.addresses.contains(old.address))
  }

  @Test func retirementPagesAreStoreScopedAndProtectLivePeers() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let origin = makeConfiguration(name: "origin", seeds: [])
    var receiver = makeConfiguration(name: "receiver", seeds: [])
    receiver.storeID = origin.storeID
    let live = makeConfiguration(name: "live", seeds: [])
    let other = makeConfiguration(name: "unrelated", seeds: [])
    let path = root.appending("origin.json").string
    let ids = Set((0..<(2 * RetirementPage.limit + 1)).map { _ in UUID() })
    var history = PeerHistory(nodeID: origin.id, cluster: origin.cluster)
    history.retire(ids.union([live.id]))
    try await history.save(path: path)
    try await withPeerHistoryRuntime(configuration: origin, historyPath: path) { [receiver] source in
      let address = await source.identity.address.description
      try await withPeerHistoryRuntime(configuration: other, historyPath: nil) { unrelated in
        _ = try await unrelated.ping(address)
        #expect(await unrelated.status().retiredIDs == nil)
      }
      try await withPeerHistoryRuntime(configuration: live, historyPath: nil) { active in
        try await withPeerHistoryRuntime(configuration: receiver, historyPath: nil) { client in
          _ = try await client.ping(active.identity.address.description)
          for _ in 0..<4 { _ = try await client.ping(address) }
          #expect(await client.status().retiredIDs == ids)
        }
      }
    }
  }

  @Test func historyKeepsRecentAddressesAndIsScopedToTheNodeAndCluster() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let path = root.appending("history/peers.json").string
    let owner = UUID()
    var history = try await PeerHistory.load(path: path, nodeID: owner, cluster: "test")
    #expect(history.peers.isEmpty)
    for number in 0..<300 {
      let node = historyIdentity(id: UUID(), port: 10_000 + number)
      history.record(node, at: Date(timeIntervalSince1970: Double(number)))
    }
    #expect(history.peers.count == 256)
    #expect(history.addresses.first?.port == 10_299)
    #expect(history.addresses.last?.port == 10_044)
    history.record(historyIdentity(id: owner, port: 7331), at: Date(timeIntervalSince1970: 1000))
    #expect(!history.peers.contains { $0.id == owner })

    let peer = try #require(history.peers.first)
    history.record(historyIdentity(id: peer.id, port: 7332), at: Date(timeIntervalSince1970: 1000))
    #expect(history.addresses.first?.port == 7332)
    #expect(!history.addresses.contains(peer.address))
    let replacement = historyIdentity(id: UUID(), port: 7332)
    history.record(replacement, at: Date(timeIntervalSince1970: 1001))
    #expect(!history.peers.contains { $0.id == peer.id })
    #expect(history.peers.first?.id == replacement.id)

    try await history.save(path: path)
    let restored = try await PeerHistory.load(path: path, nodeID: owner, cluster: "test")
    #expect(restored.addresses == history.addresses)
    #expect(restored.peers.first?.lastSeen == history.peers.first?.lastSeen)
    #expect(try await PeerHistory.load(path: path, nodeID: UUID(), cluster: "test").peers.isEmpty)
    #expect(try await PeerHistory.load(path: path, nodeID: owner, cluster: "other").peers.isEmpty)
    let info = try await files.info(forFileAt: FilePath(path), infoAboutSymbolicLink: true)
    #expect(info?.permissions == .ownerReadWrite)
  }

  @Test func restartFindsLearnedPeerWithoutOriginalSeedAndOutagesPreserveHistory() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let path = root.appending("peers.json").string
    try await withPeerHistoryRuntime(configuration: makeConfiguration(name: "seed", seeds: []), historyPath: nil) {
      seed in
      let seedIdentity = await seed.status().node
      try await withPeerHistoryRuntime(
        configuration: makeConfiguration(name: "survivor", seeds: [seedIdentity.address]), historyPath: nil
      ) { survivor in
        let survivorIdentity = await survivor.status().node
        let configuration = makeConfiguration(name: "joining", seeds: [seedIdentity.address])
        try await withPeerHistoryRuntime(configuration: configuration, historyPath: path) { joining in
          try await historyEventually {
            await joining.status().members.filter { $0.state == .alive }.count == 2
          }
        }
        let saved = try await PeerHistory.load(path: path, nodeID: configuration.id, cluster: configuration.cluster)
        #expect(saved.peers.contains { $0.id == survivorIdentity.id })
        await seed.shutdown()

        var restarted = configuration
        restarted.seeds = []
        try await withPeerHistoryRuntime(configuration: restarted, historyPath: path) { joining in
          try await historyEventually {
            await joining.status().members.contains { $0.node.id == survivorIdentity.id && $0.state == .alive }
          }
          await survivor.shutdown()
          try await historyEventually {
            await joining.status().members.contains { $0.node.id == survivorIdentity.id && $0.state == .unreachable }
          }
        }
        let retained = try await PeerHistory.load(path: path, nodeID: configuration.id, cluster: configuration.cluster)
        #expect(retained.peers.contains { $0.id == survivorIdentity.id })
      }
    }
  }

  @Test func retirementStopsProbesAndRejectsStaleGossipAcrossRestarts() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let path = root.appending("peers.json").string
    let configuration = makeConfiguration(name: "observer", seeds: [])
    try await withPeerHistoryRuntime(configuration: makeConfiguration(name: "old", seeds: []), historyPath: nil) {
      old in
      let peer = await old.identity
      try await withPeerHistoryRuntime(configuration: configuration, historyPath: path) { observer in
        _ = try await observer.ping(peer.address.description)
        try await historyEventually { await observer.status().members.first?.state == .alive }
        await #expect(throws: IndraError.self) { try await observer.retire([peer.id]) }
        await old.shutdown()
        try await historyEventually { await observer.status().members.first?.state == .unreachable }
        await #expect(throws: IndraError.self) { try await observer.retire([peer.id, UUID()]) }
        await #expect(throws: IndraError.self) { try await observer.retire([configuration.id]) }
        #expect(await observer.status().members.first?.node.id == peer.id)
        try await observer.retire([peer.id])
        try await observer.retire([peer.id])
        #expect(await observer.status().members.isEmpty)
        let saved = try await PeerHistory.load(path: path, nodeID: configuration.id, cluster: configuration.cluster)
        #expect(saved.isRetired(peer.id))
        #expect(saved.addresses.isEmpty)
        let before = await observer.monitor()
        try await historyEventually { await observer.monitor().protocolPeriod >= before.protocolPeriod + 4 }
        #expect(await observer.monitor().outbound.ping == before.outbound.ping)
        #expect(await observer.status().discoveryErrors.isEmpty)
      }
      try await withPeerHistoryRuntime(configuration: configuration, historyPath: path) { observer in
        let sender = historyIdentity(id: UUID(), port: 12345)
        _ = try await observer.receive(
          MembershipRequest(
            version: 1, cluster: configuration.cluster, node: sender,
            probe: .ping(
              sequenceNumber: 1, payload: [GossipMember(node: peer, status: .alive(100), protocolPeriod: 100)])))
        #expect(await observer.status().members.allSatisfy { $0.node.id != peer.id })
        await #expect(throws: IndraError.self) {
          _ = try await observer.receive(
            MembershipRequest(
              version: 1, cluster: configuration.cluster, node: peer, probe: .ping(sequenceNumber: 2, payload: [])))
        }
        var replacement = makeConfiguration(name: "new", seeds: [])
        replacement.port = peer.address.port
        try await withPeerHistoryRuntime(configuration: replacement, historyPath: nil) { new in
          let result = try await observer.ping(peer.address.description)
          #expect(result.node.id == (await new.identity.id))
        }
      }
    }
  }

  @Test func retirementHandlesFailedDiscoveryWithoutRemovingSeedsOrOtherOfflinePeers() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let path = root.appending("peers.json").string
    let old = historyIdentity(id: UUID(), port: 1)
    let seed = historyIdentity(id: UUID(), port: 2)
    let configuration = makeConfiguration(name: "observer", seeds: [seed.address])
    var history = PeerHistory(nodeID: configuration.id, cluster: configuration.cluster)
    history.record(seed, at: .now)
    history.record(old, at: .now)
    try await history.save(path: path)
    try await withPeerHistoryRuntime(configuration: configuration, historyPath: path) { observer in
      try await historyEventually { await observer.status().discoveryErrors.count == 2 }
      await #expect(throws: IndraError.self) { try await observer.retire([seed.id, old.id]) }
      try await observer.retire([old.id])
      let saved = try await PeerHistory.load(path: path, nodeID: configuration.id, cluster: configuration.cluster)
      #expect(saved.addresses == [seed.address])
      #expect(saved.retiredIDs == [old.id])
      #expect(await observer.status().discoveryErrors[old.address.description] == nil)
    }
  }

  @Test(arguments: [false, true])
  func invalidOrUnavailableHistoryFallsBackToSeeds(corrupt: Bool) async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let path = root.appending("peers.json").string
    try await withPeerHistoryRuntime(configuration: makeConfiguration(name: "seed", seeds: []), historyPath: nil) {
      seed in
      let seedIdentity = await seed.status().node
      let configuration = makeConfiguration(name: "joining", seeds: [seedIdentity.address])
      if corrupt {
        try await "invalid JSON".write(
          toFileAt: FilePath(path), absoluteOffset: 0, options: .newFile(replaceExisting: false, permissions: nil))
      } else {
        let reservation = try await TCP.listen(host: "127.0.0.1", port: 0)
        let port = try #require(reservation.channel.localAddress?.port)
        try await reservation.channel.close()
        var history = PeerHistory(nodeID: configuration.id, cluster: configuration.cluster)
        history.record(historyIdentity(id: UUID(), port: port), at: .now)
        try await history.save(path: path)
      }
      try await withPeerHistoryRuntime(configuration: configuration, historyPath: path) { joining in
        try await historyEventually {
          await joining.status().members.contains { $0.node.id == seedIdentity.id && $0.state == .alive }
        }
        #expect(await joining.status().members.count == 1)
        try await historyEventually { await joining.status().discoveryErrors["peer-history"] == nil }
      }
      let saved = try await PeerHistory.load(path: path, nodeID: configuration.id, cluster: configuration.cluster)
      #expect(saved.peers.contains { $0.id == seedIdentity.id })
    }
  }

  @Test func obsoleteSeedsAreNotRetriedWhileConnectedThroughHistory() async throws {
    let files = FileSystem.shared
    let root = try await files.createTemporaryDirectory(template: files.temporaryDirectory.appending("XXXXXXXX"))
    defer { _ = try? await files.removeItem(at: root, strategy: .sequential, recursively: true) }
    let path = root.appending("peers.json").string
    let reservation = try await TCP.listen(host: "127.0.0.1", port: 0)
    let obsolete = PeerAddress(host: "127.0.0.1", port: try #require(reservation.channel.localAddress?.port))
    try await reservation.channel.close()
    try await withPeerHistoryRuntime(configuration: makeConfiguration(name: "peer", seeds: []), historyPath: nil) {
      peer in
      let peerIdentity = await peer.status().node
      let configuration = makeConfiguration(name: "joining", seeds: [obsolete])
      var history = PeerHistory(nodeID: configuration.id, cluster: configuration.cluster)
      history.record(peerIdentity, at: .now)
      try await history.save(path: path)
      try await withPeerHistoryRuntime(configuration: configuration, historyPath: path) { joining in
        try await historyEventually {
          let status = await joining.status()
          return status.members.contains { $0.node.id == peerIdentity.id && $0.state == .alive }
            && status.discoveryErrors[obsolete.description] != nil
        }
        let before = await joining.monitor()
        try await historyEventually { await joining.monitor().protocolPeriod >= before.protocolPeriod + 3 }
        let after = await joining.monitor()
        #expect(!after.events.contains { $0.id > (before.events.last?.id ?? 0) && $0.peer == obsolete })
      }
    }
  }

  @Test func unavailableAddressesUseRetryBackoff() async throws {
    let reservation = try await TCP.listen(host: "127.0.0.1", port: 0)
    let address = PeerAddress(host: "127.0.0.1", port: try #require(reservation.channel.localAddress?.port))
    try await reservation.channel.close()
    try await withPeerHistoryRuntime(
      configuration: makeConfiguration(name: "joining", seeds: [address]), historyPath: nil
    ) { joining in
      try await historyEventually { await joining.status().discoveryErrors[address.description] != nil }
      let before = await joining.monitor()
      try await historyEventually { await joining.monitor().protocolPeriod >= before.protocolPeriod + 8 }
      let after = await joining.monitor()
      #expect(after.outbound.failures > before.outbound.failures)
      #expect(after.outbound.failures - before.outbound.failures < 5)
    }
  }
}

private func historyIdentity(id: UUID, port: Int) -> NodeIdentity {
  NodeIdentity(
    id: id, name: "peer", endpoint: ActorEndpoint(host: "127.0.0.1", port: port, systemID: UUID()), build: nil)
}

private func withPeerHistoryRuntime(
  configuration: NodeConfiguration, historyPath: String?, body: @Sendable (NodeRuntime) async throws -> Void
) async throws {
  let system = try await TCPActorSystem(
    host: configuration.listenHost, advertisedHost: configuration.advertisedHost, port: configuration.port,
    callTimeout: .seconds(2), connectTimeout: .seconds(1))
  let runtime = NodeRuntime(
    configuration: configuration, configurationPath: "/unused", peerHistoryPath: historyPath, system: system)
  do {
    try await runtime.start(services: [])
  } catch {
    await runtime.shutdown()
    throw error
  }
  #expect(await runtime.status().members.isEmpty)
  let membership = Task { try await runtime.runMembership() }
  do {
    try await body(runtime)
    membership.cancel()
    await runtime.shutdown()
    do { try await membership.value } catch is CancellationError {}
  } catch {
    membership.cancel()
    await runtime.shutdown()
    _ = try? await membership.value
    throw error
  }
}

private func historyEventually(_ condition: @Sendable () async throws -> Bool) async throws {
  let deadline = ContinuousClock.now.advanced(by: .seconds(15))
  while try await !condition() {
    guard ContinuousClock.now < deadline else { throw IndraError("Peer history condition did not become true") }
    try await Task.sleep(for: .milliseconds(25))
  }
}
