#!/usr/bin/env swift
import Foundation

private struct Failure: Error, CustomStringConvertible {
  let description: String
  init(_ message: String) { description = message }
}

private struct Fleet: Decodable {
  struct Artifact: Decodable {
    let build: [String]
    let file: String
  }
  let storeID: UUID
  let artifacts: [String: Artifact]
  let nodes: [Target]
}

private struct Target: Decodable {
  let id: UUID
  let ssh: String?
  let artifact: String
  let binary: String
  let config: String
  let restart: [String]

  func run(_ arguments: [String]) throws -> Data {
    guard let ssh else { return try execute(arguments) }
    let command = arguments.map { "'" + $0.replacingOccurrences(of: "'", with: "'\\''") + "'" }.joined(separator: " ")
    return try execute(["ssh"] + connectionOptions + [ssh, command])
  }

  func copy(_ file: String, to path: String) throws {
    if let ssh {
      _ = try execute(["scp", "-q"] + connectionOptions + [file, ssh + ":" + path])
    } else {
      _ = try execute(["cp", file, path])
    }
    let local = try execute(["shasum", "-a", "256", file]).prefix(64)
    let staged = try run(["shasum", "-a", "256", path]).prefix(64)
    guard local.count == 64, local == staged else { throw Failure("Checksum mismatch for \(id)") }
  }

  func discardUnusedStage(_ directory: String) {
    for name in ["next", "previous"] { _ = try? run(["unlink", directory + "/" + name]) }
    _ = try? run(["rmdir", directory])
  }
}

private let connectionOptions = ["-oBatchMode=yes", "-oConnectTimeout=8", "-oStrictHostKeyChecking=yes"]

private func execute(_ arguments: [String]) throws -> Data {
  guard let name = arguments.first, !name.isEmpty else { throw Failure("Empty command") }
  let process = Process()
  let output = Pipe()
  process.executableURL = URL(filePath: "/usr/bin/env")
  process.arguments = arguments
  process.standardInput = FileHandle.nullDevice
  process.standardOutput = output
  try process.run()
  let data = try output.fileHandleForReading.readToEnd() ?? Data()
  process.waitUntilExit()
  guard process.terminationStatus == 0 else {
    let detail = String(decoding: data.suffix(512), as: UTF8.self)
    throw Failure("\(name) exited with \(process.terminationStatus) \(detail)")
  }
  return data
}

private struct Build: Decodable, Equatable {
  let commit: String
  let isDirty: Bool
}

private struct Configuration: Decodable {
  let id: UUID
  let storeID: UUID
  let controlSocket: String
}

private struct Report: Decodable {
  struct Node: Decodable {
    let id: UUID
    let build: Build
    let endpoint: Endpoint
    struct Endpoint: Decodable { let node: UUID }
  }
  struct Status: Decodable {
    let node: Node
    let configurationError: String?
  }
  struct Rollout: Decodable {
    struct Group: Decodable {
      struct Store: Decodable { let storeID: UUID }
      let store: Store
      let leaderID: UUID?
      let conflictingLeaders: Bool
      let voters: Int?
      let caughtUpVoters: Int?
    }
    let raft: [Group]?
  }
  let status: Status
  let rollout: Rollout
}

private struct Service: Decodable {
  struct Registration: Decodable { let key: String }
  let node: Report.Node
  let registration: Registration
}

private struct Health {
  let node: Report.Node
  let leader: UUID
  let voters: Int
  let services: [String]
}

private struct Deployment {
  let target: Target
  let storeID: UUID
  let socket: String
  let stage: String
  let build: Build
  let before: Health

  static func health(_ target: Target, socket: String, storeID: UUID) throws -> Health {
    let options = ["--json", "--socket", socket]
    let report = try JSONDecoder().decode(Report.self, from: target.run([target.binary, "monitor"] + options))
    let node = report.status.node
    guard node.id == target.id, report.status.configurationError == nil,
      let group = report.rollout.raft?.first(where: { $0.store.storeID == storeID }),
      !group.conflictingLeaders, let leader = group.leaderID, let voters = group.voters,
      voters > 0, group.caughtUpVoters == voters
    else { throw Failure("Expected the configured node and a healthy Raft group on \(target.id)") }
    let services = try JSONDecoder().decode([Service].self, from: target.run([target.binary, "services"] + options))
    let keys = services.filter { $0.node.endpoint.node == node.endpoint.node }.map(\.registration.key).sorted()
    guard !keys.isEmpty else { throw Failure("Missing local service registrations on \(target.id)") }
    return Health(node: node, leader: leader, voters: voters, services: keys)
  }

  static func prepare(_ target: Target, storeID: UUID, file: String, commit: String, stage: String) throws -> Self {
    struct Description: Decodable { let build: Build }
    struct Compatibility: Decodable {
      let currentReadsTargetSnapshots: Bool
      let targetReadsCurrentSnapshots: Bool
      let configRewriteRequired: Bool
    }
    let config = try JSONDecoder().decode(Configuration.self, from: target.run(["cat", target.config]))
    guard config.storeID == storeID, config.id == target.id else { throw Failure("Unexpected node configuration") }
    let before = try health(target, socket: config.controlSocket, storeID: storeID)
    try target.copy(file, to: stage + "/next")
    _ = try target.run(["chmod", "755", stage + "/next"])
    _ = try target.run([stage + "/next", "config", "check", "--config", target.config])
    let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
    try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: false, attributes: nil)
    defer { try? FileManager.default.removeItem(at: directory) }
    func describe(_ binary: String, _ name: String) throws -> Build {
      let data = try target.run([binary, "upgrade", "describe", "--json"])
      try data.write(to: directory.appendingPathComponent(name))
      return try JSONDecoder().decode(Description.self, from: data).build
    }
    let current = try describe(target.binary, "current")
    let next = try describe(stage + "/next", "target")
    guard current == before.node.build, next == Build(commit: commit, isDirty: false) else {
      throw Failure("Installed binary differs from running daemon or candidate differs from clean HEAD")
    }
    let check = try execute([
      "indra", "upgrade", "preflight", "--current", directory.appendingPathComponent("current").path,
      "--target", directory.appendingPathComponent("target").path, "--json"
    ])
    let formats = try JSONDecoder().decode(Compatibility.self, from: check)
    guard formats.currentReadsTargetSnapshots, formats.targetReadsCurrentSnapshots, !formats.configRewriteRequired
    else { throw Failure("Incompatible snapshot or configuration formats") }
    _ = try target.run(["cp", "-p", target.binary, stage + "/previous"])
    return Self(
      target: target, storeID: storeID, socket: config.controlSocket, stage: stage, build: next, before: before)
  }

  func ready() throws -> Health {
    let current = try Self.health(target, socket: socket, storeID: storeID)
    guard current.node.endpoint.node == before.node.endpoint.node, current.voters == before.voters,
      current.services == before.services
    else { throw Failure("Cluster changed during staging") }
    return current
  }

  func restartAndVerify(_ expected: Build) async throws {
    _ = try target.run(target.restart)
    let deadline = ContinuousClock.now + .seconds(90)
    var reason = "Previous process still running or services missing"
    repeat {
      try await Task.sleep(for: .seconds(1))
      do {
        let current = try Self.health(target, socket: socket, storeID: storeID)
        if current.node.build == expected, current.node.endpoint.node != before.node.endpoint.node,
          current.voters == before.voters, current.services == before.services
        {
          return
        }
      } catch { reason = String(describing: error) }
    } while ContinuousClock.now < deadline
    throw Failure("Health check failed for \(target.id). \(reason)")
  }

  func apply() async throws {
    _ = try ready()
    _ = try target.run(["cmp", target.binary, stage + "/previous"])
    print("Updating \(target.id), backup in \(stage)")
    do {
      _ = try target.run(["mv", "-f", stage + "/next", target.binary])
      try await restartAndVerify(build)
    } catch {
      let cause = error
      do {
        _ = try target.run(["cp", "-p", stage + "/previous", stage + "/restore"])
        _ = try target.run(["mv", "-f", stage + "/restore", target.binary])
        try await restartAndVerify(before.node.build)
      } catch {
        throw Failure("Update failed (\(cause)). Rollback failed (\(error)). Backup in \(stage)")
      }
      throw Failure("Restored \(target.id) after \(cause)")
    }
  }
}

private func rollout(_ path: String, apply: Bool) async throws {
  let fleet = try JSONDecoder().decode(Fleet.self, from: Data(contentsOf: URL(filePath: path)))
  guard !fleet.nodes.isEmpty, Set(fleet.nodes.map(\.id)).count == fleet.nodes.count,
    fleet.nodes.allSatisfy({ target in
      target.binary.hasPrefix("/") && target.config.hasPrefix("/") && !target.restart.isEmpty
        && (target.ssh.map { !$0.isEmpty && !$0.hasPrefix("-") && !$0.contains(":") } ?? true)
    })
  else { throw Failure("Supply distinct nodes, absolute paths, SSH aliases and explicit restart commands") }
  let commit = String(decoding: try execute(["git", "rev-parse", "HEAD"]), as: UTF8.self)
    .trimmingCharacters(in: .whitespacesAndNewlines)
  guard try execute(["git", "status", "--porcelain"]).isEmpty else { throw Failure("Build from a clean checkout") }
  // Different Swift SDKs can publish to the same .build/release link.
  let cache = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
  try FileManager.default.createDirectory(
    at: cache, withIntermediateDirectories: false, attributes: [.posixPermissions: 0o700])
  defer { try? FileManager.default.removeItem(at: cache) }
  var files: [String: String] = [:]
  for key in Set(fleet.nodes.map(\.artifact)).sorted() {
    guard let artifact = fleet.artifacts[key] else { throw Failure("Missing build for \(key)") }
    print("Building \(key) at \(commit)")
    _ = try execute(artifact.build)
    let copy = cache.appendingPathComponent(UUID().uuidString)
    try FileManager.default.copyItem(atPath: artifact.file, toPath: copy.path)
    files[key] = copy.path
  }
  var pending: [Deployment] = []
  defer {
    for item in pending { item.target.discardUnusedStage(item.stage) }
  }
  for target in fleet.nodes {
    guard let file = files[target.artifact] else { throw Failure("Missing artifact") }
    let stage = target.binary + ".rollout-" + UUID().uuidString
    _ = try target.run(["mkdir", "-m", "700", stage])
    var staged = false
    defer { if !staged { target.discardUnusedStage(stage) } }
    let item = try Deployment.prepare(target, storeID: fleet.storeID, file: file, commit: commit, stage: stage)
    print("Verified \(target.id)")
    if item.before.node.build != item.build {
      pending.append(item)
      staged = true
    }
  }
  guard apply else { return }
  while let first = pending.first {
    let leader = try first.ready().leader
    let index = pending.firstIndex { $0.target.id != leader } ?? 0
    let next = pending.remove(at: index)
    try await next.apply()
    print("Healthy \(next.target.id)")
  }
}

do {
  let arguments = CommandLine.arguments
  guard arguments.count == 3, ["--check", "--apply"].contains(arguments[1]) else {
    throw Failure("Usage: swift Scripts/rollout.swift --check|--apply fleet.json")
  }
  try await rollout(arguments[2], apply: arguments[1] == "--apply")
} catch {
  try? FileHandle.standardError.write(contentsOf: Data("\(error)\n".utf8))
  exit(1)
}
