import Crypto
import NIOCore

/// The leaf and all pages of its immutable value chain publish in the same pager batch.
enum DiskOverflow {
  private static let magic: UInt32 = 0x4254_4f31  // BTO1
  private static let capacity = DiskPageFormat.pageSize - 12 - SHA256.byteCount

  static func store(_ record: DiskRecord, using pager: borrowing DiskPager, in batch: inout DiskPager.Batch)
    throws(DiskBTreeError) -> DiskRecord
  {
    guard record.size > DiskPageFormat.inlineLimit, case .inline(let bytes) = record.payload else { return record }
    var next: Int64 = -1
    for offset in stride(from: (bytes.count - 1) / capacity * capacity, through: 0, by: -capacity) {
      var page = ByteBuffer()
      page.writeInteger(magic)
      page.writeInteger(next)
      page.writeBytes(bytes[offset..<min(bytes.count, offset + capacity)])
      DiskPageFormat.seal(&page)
      next = try pager.stage(page, in: &batch)
    }
    return DiskRecord(key: record.key, payload: .overflow(firstPage: next, byteCount: bytes.count))
  }

  static func load(first: Int64, count: Int, from view: borrowing DiskPager.View) async throws(DiskBTreeError)
    -> (bytes: [UInt8], pages: [Int64])
  {
    var bytes: [UInt8] = []
    bytes.reserveCapacity(count)
    var pages: [Int64] = []
    var id = first
    while bytes.count < count {
      guard !Task.isCancelled else { throw .cancelled }
      let remaining = count - bytes.count
      let size = min(capacity, remaining)
      var page = try DiskPageFormat.verifiedContents(try await view.read(id), at: id)
      guard page.readInteger(as: UInt32.self) == magic, let next = page.readInteger(as: Int64.self),
        remaining <= capacity ? next == -1 : (0..<view.pageCount).contains(next),
        let chunk = page.readSlice(length: size), DiskPageFormat.hasValidPadding(page)
      else { throw .corruptStore(cause: .invalidPage(pageID: id)) }
      pages.append(id)
      bytes.append(contentsOf: chunk.readableBytesView)
      id = next
    }
    return (bytes, pages)
  }
}
