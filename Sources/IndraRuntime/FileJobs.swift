import SystemPackage
import _NIOFileSystem

extension DurableJobs {
  /// Only blob references enter the durable job record. Each attempt gets its own scratch directory.
  public func registerFileJob<Job: JobDefinition>(
    _ job: Job.Type, queue: String, maxConcurrent: Int, blobs: any BlobStore, outputCopies: Int,
    scratchDirectory: String,
    handler: @escaping @Sendable (_ input: String, _ output: String, _ context: JobContext<Job>) async throws -> Void
  ) async throws where Job.Input == BlobRef, Job.Output == BlobRef {
    guard outputCopies > 0 else { throw BlobStoreError.invalidCopyCount }
    let parent = FilePath(scratchDirectory)
    guard parent.isAbsolute else { throw IndraError("Specify an absolute job scratch directory") }
    try await register(job, queue: queue, maxConcurrent: maxConcurrent) { input, context in
      try await FileSystem.shared.withTemporaryDirectory(
        prefix: parent, options: .init(followSymbolicLinks: false, closeOnExec: true)
      ) { _, root in
        let source = root.appending("input")
        let output = root.appending("output")
        try await blobs.get(input, to: source.string)
        try Task.checkCancellation()
        try await handler(source.string, output.string, context)
        try Task.checkCancellation()
        guard try await FileSystem.shared.info(forFileAt: output, infoAboutSymbolicLink: true)?.type == .regular else {
          throw JobFailure.permanent(code: "missing-file-output")
        }
        return try await blobs.put(fileAt: output.string, copies: outputCopies)
      }
    }
  }
}
