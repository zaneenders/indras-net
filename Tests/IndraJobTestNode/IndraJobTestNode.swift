import Foundation
import IndraNode
import UnixSignals

@main
package struct JobTestNode {
  private enum CrashJob: JobDefinition {
    typealias Input = String
    typealias Output = String

    enum Stage: UInt8, JobStage { case working = 1 }

    static let name = "crash"
    static let version: UInt32 = 1
    static let attemptPolicy = JobAttemptPolicy<Stage>.whileProgressing(
      startWithin: .seconds(5), stallAfter: [.working: .seconds(5)])
  }

  package static let enableWorkerCommand = "test.jobs.enable-worker"
  package static let submitCommand = "test.jobs.submit"

  static func main() async throws {
    let arguments = Array(CommandLine.arguments.dropFirst())
    guard arguments.count == 3, arguments[0] == "daemon", arguments[1] == "--config" else {
      throw IndraError("Expected daemon --config PATH")
    }
    let configuration = try await NodeConfigurationFile(loading: arguments[2])
    let signals = await UnixSignalsSequence(trapping: [.sigterm])
    do {
      try await withThrowingTaskGroup(of: Void.self) { tasks in
        tasks.addTask {
          try await runNode(configuration: configuration, services: [install]) { _ in }
        }
        tasks.addTask {
          for await _ in signals { return }
        }
        defer { tasks.cancelAll() }
        _ = try await tasks.next()
      }
    } catch is CancellationError {}
  }

  private static let install: ServiceInstaller = { context in
    let queue = "work"
    try await context.receptionist.registerCommand(enableWorkerCommand) { (_: Bool) in
      try await context.jobs.register(CrashJob.self, queue: queue, maxConcurrent: 1) { input, attempt in
        if attempt.attempt == 1 {
          try attempt.report(stage: .working, completed: 1)
          try await Task.sleep(for: .seconds(60))
        }
        return input.uppercased()
      }
      return true
    }
    try await context.receptionist.registerCommand(submitCommand) { (jobID: UUID) in
      let submission = try JobSubmission(
        JobID<CrashJob>(jobID), input: "recover me",
        options: JobOptions(
          queue: queue, notBefore: .now, maximumAttempts: 2, initialRetryDelay: .zero, maximumRetryDelay: .zero))
      var batch = StateBatch()
      batch.enqueue(submission)
      try await context.state.commit(batch, requestID: jobID)
      return jobID
    }
  }
}
