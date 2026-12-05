import ArgumentParser
import IndraNode
import IndraRaft

struct Upgrade: AsyncParsableCommand {
  static let configuration = CommandConfiguration(
    abstract: "Inspect build and snapshot compatibility without starting a daemon.",
    subcommands: [Describe.self, Preflight.self])

  struct Describe: AsyncParsableCommand {
    static let configuration = CommandConfiguration(abstract: "Describe this binary's config and snapshot formats.")
    @Flag(help: "Print JSON metadata for preflight.") var json = false

    func run() throws {
      if json {
        try printJSON(BuildCompatibility.current)
      } else {
        printCompatibility(BuildCompatibility.current, label: "Build")
      }
    }
  }

  struct Preflight: AsyncParsableCommand {
    static let configuration = CommandConfiguration(
      abstract: "Compare metadata captured from current and target binaries.")
    @Option(help: "Current binary's upgrade describe --json file.") var current: String
    @Option(help: "Target binary's upgrade describe --json file.") var target: String
    @Option(help: "Existing snapshot file to inspect read-only; repeat for each snapshot.") var snapshot: [String] = []
    @Flag(help: "Print JSON.") var json = false

    func run() async throws {
      let report = try await UpgradePreflight.check(
        current: BuildCompatibility.load(path: current), target: BuildCompatibility.load(path: target),
        snapshots: snapshot)
      if json {
        try printJSON(report)
      } else {
        printCompatibility(report.current, label: "Current")
        printCompatibility(report.target, label: "Target")
        print("Config rewrite required: \(report.configRewriteRequired)")
        print("Target reads current snapshot writes: \(report.targetReadsCurrentSnapshots)")
        print("Rollback: current reads target snapshot writes: \(report.currentReadsTargetSnapshots)")
        for snapshot in report.snapshots {
          print(
            "\(snapshot.path): format \(snapshot.formatVersion), current reads: \(snapshot.currentCanRead), target reads: \(snapshot.targetCanRead)"
          )
        }
        print(report.assessment)
      }
      if !report.compatible { throw ExitCode.failure }
    }
  }
}

private func printCompatibility(_ metadata: BuildCompatibility, label: String) {
  print("\(label): \(metadata.build.summary)")
  print("Config schema revision: \(metadata.configSchemaRevision)")
  print("Raft snapshots: reads \(metadata.snapshotReadVersions), writes \(metadata.snapshotWriteVersion)")
}
