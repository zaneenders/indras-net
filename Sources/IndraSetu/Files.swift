import Foundation
import IndraRuntime
import NIOCore
import TCPActorSystem
import _NIOFileSystem

package struct SharedFile: Codable, Sendable {
  package let name: String
  package let size: Int64
}

struct SharedDirectory: Sendable {
  let root: FilePath
  let journal: StagingJournal

  init(path: String, journal: StagingJournal) async throws {
    self.journal = journal
    let root = FilePath(path)
    guard root.isAbsolute else { throw IndraError("Specify an absolute shared directory") }
    try await createPrivateDirectory(at: root)
    self.root = root
  }

  func path(for name: String) throws -> FilePath {
    guard Self.isValidName(name) else { throw IndraError("Invalid shared file name") }
    return root.appending(name)
  }

  private static func isValidName(_ name: String) -> Bool {
    !name.isEmpty && name.utf8.first != 0x2E && name.utf8.count <= 255
      && !name.utf8.contains(47) && !name.utf8.contains(92)
      && !name.unicodeScalars.contains(where: CharacterSet.controlCharacters.contains)
  }

  func list() async throws -> [SharedFile] {
    try await FileSystem.shared.withDirectoryHandle(
      atPath: root, options: .init(followSymbolicLinks: true, closeOnExec: true)
    ) { directory in
      var files: [SharedFile] = []
      for try await entries in directory.listContents(recursive: false).batched() {
        try Task.checkCancellation()
        for entry in entries {
          guard let name = String(validating: entry.name), Self.isValidName(name),
            let info = try await FileSystem.shared.info(forFileAt: entry.path, infoAboutSymbolicLink: true),
            info.type == .regular
          else { continue }
          files.append(SharedFile(name: name, size: info.size))
        }
      }
      files.sort { $0.name.utf8.lexicographicallyPrecedes($1.name.utf8) }
      return files
    }
  }
}

struct FileSink: DataSink {
  private let file: StagedFile

  static func validate(size: Int64) throws {
    guard (0...1_099_511_627_776).contains(size) else { throw IndraError("File exceeds the 1 TiB limit") }
  }

  init(path: FilePath, journal: StagingJournal) async throws {
    guard try await FileSystem.shared.info(forFileAt: path, infoAboutSymbolicLink: true) == nil else {
      throw IndraError("Destination already exists: \(path)")
    }
    file = try await StagedFile(path: path, publication: .createOnly, journal: journal)
  }

  func write(_ bytes: ByteBuffer, at offset: Int64) async throws {
    try await file.write(bytes, at: offset)
  }

  func commit(receipt: TransferReceipt) async throws { try await file.commit() }

  func abort() async { await file.abort() }
}
