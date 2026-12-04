struct DiskTreeReader<Partition: DiskBTreeKey, SortKey: DiskBTreeKey, Value: DiskBTreeValue>: Sendable, ~Escapable {
  typealias Page = DiskPage<Partition, SortKey>
  typealias Leaf = Page.Leaf
  typealias Key = Page.Key
  typealias ScanPage = DiskBTree<Partition, SortKey, Value>.ScanPage

  struct Reference {
    let id: Int64
    let level: UInt8?
    let lowerBound: Key?
    let upperBound: Key?

    static func root(_ id: Int64) -> Self {
      Self(id: id, level: nil, lowerBound: nil, upperBound: nil)
    }
  }

  struct Ancestor {
    let reference: Reference
    let branch: Page.Branch
    var childIndex: Int

    var child: Reference {
      Reference(
        id: branch.children[childIndex], level: branch.level - 1,
        lowerBound: childIndex == 0 ? reference.lowerBound : branch.separators[childIndex - 1],
        upperBound: childIndex == branch.separators.count ? reference.upperBound : branch.separators[childIndex])
    }
  }

  private let view: DiskPager.View

  @_lifetime(copy view)
  init(view: DiskPager.View) {
    self.view = view
  }

  func validateRoot() async throws(DiskBTreeError) {
    if let rootPageID = view.rootPageID {
      _ = try await readPage(.root(rootPageID))
    }
  }

  func value(for partition: Partition, sortKey: SortKey) async throws(DiskBTreeError) -> Value? {
    let key = Key(partition: partition, sortKey: sortKey)
    let (leaf, path) = try await lookupLeaf(for: key)
    guard let record = leaf.value(for: key) else { return nil }
    return try await decode(record, path: path).value
  }

  func decode(_ record: DiskRecord, path: [Ancestor]) async throws(DiskBTreeError) -> (value: Value, pages: [Int64]) {
    guard let id = path.last?.child.id ?? view.rootPageID else { throw .corruptStore(cause: .invalidManifest) }
    switch record.payload {
    case .inline(let bytes):
      return try (DiskRecord.decoded(bytes, as: Value.self, at: id), [])
    case .overflow(let first, let count):
      let chain = try await DiskOverflow.load(first: first, count: count, from: view)
      return try (DiskRecord.decoded(chain.bytes, as: Value.self, at: id), chain.pages)
    }
  }

  func scan(partition: Partition, range: Range<SortKey>?, after: SortKey?, limit: Int, byteLimit: Int)
    async throws(DiskBTreeError) -> ScanPage
  {
    guard limit > 0 else { throw .invalidScanLimit(limit) }
    guard byteLimit > 0 else { throw .invalidScanLimit(byteLimit) }
    guard let rootPageID = view.rootPageID else { return ScanPage(entries: [], nextAfter: nil) }
    let startKey = after.map { Key(partition: partition, sortKey: $0) }
    let lowerBound = range.map { Key(partition: partition, sortKey: $0.lowerBound) }
    let isAtOrAfterStart: (Key) -> Bool = { key in
      if let startKey, key <= startKey { return false }
      if let lowerBound { return key >= lowerBound }
      return key.partition >= partition
    }
    var path: [Ancestor] = []
    var leaf = try await descend(from: .root(rootPageID), where: isAtOrAfterStart, onto: &path)
    var start = leaf.partitioningIndex(where: isAtOrAfterStart)
    var entries: [ScanPage.Entry] = []
    var bytes = 0
    while true {
      for entry in leaf.entries[start...] {
        guard entry.key.partition == partition, range?.contains(entry.key.sortKey) ?? true
        else { return ScanPage(entries: entries, nextAfter: nil) }
        let size = entry.value.encodedValueSize + entry.value.key.count
        if entries.count == limit || (!entries.isEmpty && size > byteLimit - bytes) {
          return ScanPage(entries: entries, nextAfter: entries.last?.sortKey)
        }
        bytes += size
        entries.append(.init(sortKey: entry.key.sortKey, value: try await decode(entry.value, path: path).value))
      }
      guard let next = try await nextLeaf(in: partition, onto: &path) else {
        return ScanPage(entries: entries, nextAfter: nil)
      }
      leaf = next
      start = 0
    }
  }

  func lookupLeaf(for key: Key) async throws(DiskBTreeError) -> (Leaf, [Ancestor]) {
    guard let rootPageID = view.rootPageID else { return (Leaf(), []) }
    var path: [Ancestor] = []
    let leaf = try await descend(from: .root(rootPageID), where: { $0 > key }, onto: &path)
    return (leaf, path)
  }

  private func descend(
    from start: Reference, where isInSuffix: (Key) -> Bool, onto path: inout [Ancestor]
  ) async throws(DiskBTreeError) -> Leaf {
    var reference = start
    while true {
      switch try await readPage(reference) {
      case .leaf(let leaf):
        return leaf
      case .branch(let branch):
        let index = Page.partitioningIndex(in: branch.separators, where: isInSuffix)
        let step = Ancestor(reference: reference, branch: branch, childIndex: index)
        path.append(step)
        reference = step.child
      }
    }
  }

  private func nextLeaf(in partition: Partition, onto path: inout [Ancestor]) async throws(DiskBTreeError) -> Leaf? {
    while var step = path.popLast() {
      step.childIndex += 1
      if step.childIndex < step.branch.children.count {
        let child = step.child
        if let lower = child.lowerBound, lower.partition > partition { return nil }
        path.append(step)
        return try await descend(from: child, where: { _ in true }, onto: &path)
      }
    }
    return nil
  }

  func readPage(_ reference: Reference) async throws(DiskBTreeError) -> Page {
    let invalid = DiskBTreeError.corruptStore(cause: .invalidPage(pageID: reference.id))
    let bytes = try await view.read(reference.id)
    let page = try Page.decode(bytes, at: reference.id)
    if let level = reference.level, level != page.level { throw invalid }

    let first: Key?
    let last: Key?
    switch page {
    case .leaf(let leaf):
      if reference.level != nil, leaf.entries.isEmpty { throw invalid }
      first = leaf.entries.first?.key
      last = leaf.entries.last?.key
    case .branch(let branch):
      guard branch.children.allSatisfy({ $0 < view.pageCount }) else { throw invalid }
      first = branch.separators.first
      last = branch.separators.last
    }
    if let lower = reference.lowerBound, let first {
      guard first >= lower, page.level == 0 || first != lower else { throw invalid }
    }
    if let upper = reference.upperBound, let last, last >= upper { throw invalid }
    return page
  }
}
