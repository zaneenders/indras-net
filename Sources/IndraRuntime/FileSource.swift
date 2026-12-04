package import NIOCore
package import SystemPackage
package import TCPActorSystem
package import _NIOFileSystem

package struct FileSource: DataSource {
  private let handle: ReadFileHandle
  package let info: FileInfo

  package init(path: FilePath, followLinks: Bool) async throws {
    guard let name = path.lastComponent else { throw IndraError("Expected a regular file") }
    let parent = path.removingLastComponent()
    let handle = try await FileSystem.shared.withDirectoryHandle(
      atPath: parent.isEmpty ? FilePath(".") : parent, options: .init(followSymbolicLinks: true, closeOnExec: true)
    ) { directory in
      // SwiftNIO opens files relative to a directory handle with O_NONBLOCK.
      try await directory.openFile(
        forReadingAt: FilePath().appending(name), options: .init(followSymbolicLinks: followLinks, closeOnExec: true))
    }
    do {
      let info = try await handle.info()
      guard info.type == .regular else { throw IndraError("Expected a regular file") }
      self.info = info
      self.handle = handle
    } catch {
      await withTaskCancellationShield { try? await handle.close() }
      throw error
    }
  }

  package func read(at offset: Int64, maximumBytes: Int) async throws -> ByteBuffer {
    let bytes = try await handle.readChunk(fromAbsoluteOffset: offset, length: .bytes(Int64(maximumBytes)))
    if bytes.readableBytes == 0 {
      let final = try await handle.info()
      guard final.size == info.size, final.lastDataModificationTime == info.lastDataModificationTime else {
        throw IndraError("Source file changed during the transfer")
      }
    }
    return bytes
  }

  package func close() async { await withTaskCancellationShield { try? await handle.close() } }
}
