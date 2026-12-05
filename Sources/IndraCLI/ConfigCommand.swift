import ArgumentParser
import IndraNode

struct Config: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Inspect node configuration files.", subcommands: [Check.self])

  struct Check: AsyncParsableCommand {
    static let configuration = CommandConfiguration(
      abstract: "Validate a staged configuration without writing it or starting a daemon.")
    @Option(help: "Configuration file to validate.") var config: String

    func run() async throws {
      let configuration = try await NodeConfiguration.load(path: config)
      print("Valid configuration: \(config) (schema revision \(configuration.version))")
    }
  }
}
