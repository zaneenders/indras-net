import IndraNode
import Testing

@Test func indraNodeExposesDocumentTypes() {
  func field(_ name: String, in document: Document) -> AttributeValue? { document[name] }

  let value = StateValue.document(["done": .bool(true)])
  guard case .document(let document) = value else {
    Issue.record("Expected a document")
    return
  }
  #expect(field("done", in: document) == .bool(true))
}
