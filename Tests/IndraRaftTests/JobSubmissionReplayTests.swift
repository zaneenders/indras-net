import Foundation
import Synchronization
import TCPActorSystem
import Testing
import _NIOFileSystem

@testable import IndraRaft
@testable import IndraRuntime

struct JobSubmissionReplayTests {
  private enum Example: JobDefinition {
    typealias Input = VariableEncoding
    typealias Output = String
    enum Stage: UInt8, JobStage {
      case publish = 20
      case prepare = 10
    }

    static let attemptPolicy: JobAttemptPolicy<Stage> = .whileProgressing(
      startWithin: .seconds(30), stallAfter: [.publish: .seconds(1), .prepare: .milliseconds(500)])
    static let name = "example"
    static let version: UInt32 = 3
  }

  @Test func submittedStagePolicyHasCanonicalOrderAndExactTimeouts() throws {
    let policy = try StoredJobAttemptPolicy(Example.attemptPolicy)
    #expect(
      policy
        == .whileProgressing(
          startWithin: 30_000,
          stallAfter: [
            JobStageTimeout(stage: 10, milliseconds: 500), JobStageTimeout(stage: 20, milliseconds: 1_000)
          ]))
    #expect(policy.isValid)
    #expect(policy.initialMilliseconds == 30_000)
    #expect(policy.stallMilliseconds(for: 10) == 500)
    #expect(policy.stallMilliseconds(for: 12) == nil)
    let fixed = try StoredJobAttemptPolicy(JobAttemptPolicy<NoJobStage>.fixedTimeout(.seconds(300)))
    #expect(fixed == .fixedTimeout(milliseconds: 300_000))
    #expect(fixed.stallMilliseconds(for: 0) == nil)
  }

  @Test func invalidAttemptPoliciesAreRejected() {
    for duration in [Duration.zero, .seconds(-2), .microseconds(1_500), .seconds(Int64.max)] {
      #expect(throws: IndraError.self) {
        try StoredJobAttemptPolicy(JobAttemptPolicy<NoJobStage>.fixedTimeout(duration))
      }
    }
    #expect(throws: IndraError.self) {
      try StoredJobAttemptPolicy(
        JobAttemptPolicy<NoJobStage>.whileProgressing(startWithin: .seconds(1), stallAfter: [:]))
    }
    #expect(throws: IndraError.self) {
      try StoredJobAttemptPolicy(
        JobAttemptPolicy<Example.Stage>.whileProgressing(startWithin: .seconds(1), stallAfter: [.publish: .seconds(1)]))
    }
    #expect(throws: IndraError.self) {
      try StoredJobAttemptPolicy(
        JobAttemptPolicy<Example.Stage>.whileProgressing(
          startWithin: .seconds(1), stallAfter: [.prepare: .zero, .publish: .seconds(1)]))
    }
    let one = JobStageTimeout(stage: 1, milliseconds: 100)
    let two = JobStageTimeout(stage: 2, milliseconds: 100)
    #expect(!StoredJobAttemptPolicy.whileProgressing(startWithin: 5, stallAfter: [two, one]).isValid)
    #expect(!StoredJobAttemptPolicy.whileProgressing(startWithin: 5, stallAfter: [one, one]).isValid)
    #expect(!StoredJobAttemptPolicy.whileProgressing(startWithin: 0, stallAfter: [one]).isValid)
    #expect(!StoredJobAttemptPolicy.fixedTimeout(milliseconds: -100).isValid)
  }

  private struct VariableEncoding: Codable, Sendable {
    private static let nextEncoding = Mutex(0)
    let value: String

    init(_ value: String) { self.value = value }

    init(from decoder: any Decoder) throws {
      var fields = try decoder.unkeyedContainer()
      value = try fields.decode(String.self)
      _ = try fields.decode(Int.self)
    }

    func encode(to encoder: any Encoder) throws {
      var fields = encoder.unkeyedContainer()
      try fields.encode(value)
      let revision = Self.nextEncoding.withLock {
        $0 += 1
        return $0
      }
      try fields.encode(revision)
    }
  }

  private struct SavedRequest: Codable, Equatable, Sendable {
    let requestID: UUID
    let submission: JobSubmission

    var jobBatch: StateBatch {
      var batch = StateBatch()
      batch.enqueue(submission)
      return batch
    }

    func batch(value: String) -> StateBatch {
      var batch = jobBatch
      batch.require("ticket", equals: nil)
      batch.put("ticket", value: .string(value))
      return batch
    }
  }

  @Test func storedSubmissionsReplayAfterRestartWithTheOriginalBytes() async throws {
    try await FileSystem.shared.withTemporaryDirectory(
      prefix: nil, options: .init(followSymbolicLinks: false, closeOnExec: true)
    ) { _, root in
      let configuration = NodeConfiguration(
        id: UUID(), name: "replica", cluster: "replay", storeID: UUID(),
        services: .init(
          replicaHosting: .replica(directory: root.string, startup: .bootstrap), blobDirectory: nil, setuDirectory: nil),
        controlSocket: root.appending("control.sock").string, listenHost: "127.0.0.1",
        advertisedHost: "127.0.0.1", port: 0, seeds: [], probeIntervalMilliseconds: 200, requestTimeoutMilliseconds: 500
      )
      let options = JobOptions(
        queue: "work", notBefore: Date(timeIntervalSince1970: 2_000_000_000.75), maximumAttempts: 4,
        initialRetryDelay: .microseconds(1_250), maximumRetryDelay: .seconds(2))
      let input = VariableEncoding("same logical input")
      let jobOnlyID = JobID<Example>(UUID())
      let batchID = JobID<Example>(UUID())
      let first = try SavedRequest(
        requestID: UUID(), submission: JobSubmission(jobOnlyID, input: input, options: options))
      let second = try SavedRequest(
        requestID: UUID(), submission: JobSubmission(batchID, input: input, options: options))
      let path = root.appending("requests.json").string
      try await writeNodeJSON([first, second], to: path, overwrite: false)

      try await Self.run(configuration, in: root) { context in
        let state = try await context.state
        try await state.commit(first.jobBatch, requestID: first.requestID)
        try await state.commit(second.batch(value: "created"), requestID: second.requestID)
      }

      let saved = try await readNodeJSON([SavedRequest].self, from: path, followFinalSymlink: true)
      try #require(saved == [first, second])
      try await Self.run(configuration, in: root) { context in
        let state = try await context.state
        try await state.commit(saved[0].jobBatch, requestID: saved[0].requestID)
        try await state.commit(saved[1].batch(value: "created"), requestID: saved[1].requestID)

        let decodedInput = try JSONDecoder().decode(VariableEncoding.self, from: saved[0].submission.input)
        #expect(decodedInput.value == input.value)
        let reencoded = try JobSubmission(jobOnlyID, input: decodedInput, options: options)
        #expect(reencoded.input != saved[0].submission.input)
        let changed = SavedRequest(requestID: saved[0].requestID, submission: reencoded)
        await #expect(throws: StateWriteError.requestConflict) {
          try await state.commit(changed.jobBatch, requestID: changed.requestID)
        }
        await #expect(throws: StateWriteError.requestConflict) {
          try await state.commit(saved[1].batch(value: "changed"), requestID: saved[1].requestID)
        }
        #expect(try await state.value(for: "ticket") == .string("created"))
      }

      let storage = try await RaftStorage.open(
        in: root, node: configuration.id.uuidString, cluster: configuration.cluster,
        storeID: configuration.storeID.uuidString)
      defer { try? await storage.close() }
      for request in saved {
        #expect(try await storage.job(request.submission.id)?.submission == request.submission)
        #expect(try await storage.receipt(for: request.requestID)?.outcome == .accepted)
      }
    }
  }

  private static func run(
    _ configuration: NodeConfiguration, in root: FilePath, body: @escaping ServiceInstaller
  ) async throws {
    let system = try await TCPActorSystem(
      host: "127.0.0.1", advertisedHost: "127.0.0.1", port: 0, callTimeout: .seconds(4), connectTimeout: .seconds(1))
    let runtime = NodeRuntime(
      configuration: configuration, configurationPath: root.appending("config").string, peerHistoryPath: nil,
      system: system)
    defer { await runtime.shutdown() }
    try await runtime.start(services: [StoreService.install, body])
  }
}
