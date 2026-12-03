package import ArgumentParser
import Foundation
import IndraRuntime

package struct JobsCommand: AsyncParsableCommand {
  package static let configuration = CommandConfiguration(
    commandName: "jobs", abstract: "Inspect durable jobs in the configured store.", subcommands: [List.self, Show.self])

  package init() {}

  private struct List: AsyncParsableCommand {
    static let configuration = CommandConfiguration(abstract: "List jobs in a queue.")
    @OptionGroup var control: StoreControl
    @Option(help: "Queue name.") var queue: String

    func run() async throws {
      var cursor: UUID?
      print("ID  DEFINITION  VERSION  STATE  ATTEMPTS")
      repeat {
        guard case .jobs(let jobs, let next) = try await control.request(.jobs(queue: queue, after: cursor)) else {
          throw IndraError("Unexpected daemon response")
        }
        for job in jobs {
          let state: String
          switch job.state {
          case .queued: state = "queued"
          case .running: state = "running"
          case .succeeded: state = "succeeded"
          case .failed: state = "failed"
          }
          let definition = job.submission
          print("\(definition.id)  \(definition.name)  \(definition.version)  \(state)  \(job.attempts)")
        }
        cursor = next
      } while cursor != nil
    }
  }

  private struct Show: AsyncParsableCommand {
    static let configuration = CommandConfiguration(abstract: "Show a job and its retained attempts as JSON.")
    @OptionGroup var control: StoreControl
    @Argument(help: "Job UUID.") var id: String

    private struct Detail: Encodable {
      let job: StoredJob
      let attempts: [JobAttempt]
    }

    func run() async throws {
      guard let id = UUID(uuidString: id) else { throw ValidationError("Expected a job UUID") }
      guard case .job(let job, let attempts) = try await control.request(.jobStatus(id)) else {
        throw IndraError("Unexpected daemon response")
      }
      guard let job else { throw IndraError("Job not found") }
      let encoder = JSONEncoder()
      encoder.outputFormatting = [.prettyPrinted, .sortedKeys, .withoutEscapingSlashes]
      print(String(decoding: try encoder.encode(Detail(job: job, attempts: attempts)), as: UTF8.self))
    }
  }
}
