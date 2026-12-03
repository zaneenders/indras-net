package import Foundation

package struct LogEntry: Codable, Equatable, Sendable {
  package let term: Term
  package let command: Data
  package let request: RequestIdentity?
  package let isNoOp: Bool
  package let membership: ClusterMembership?

  package init(term: Term, command: Data, request: RequestIdentity?, isNoOp: Bool) {
    self.term = term
    self.command = command
    self.request = request
    self.isNoOp = isNoOp
    self.membership = nil
  }

  package init(term: Term, membership: ClusterMembership) {
    self.term = term
    self.command = Data()
    self.request = nil
    self.isNoOp = false
    self.membership = membership
  }

  private enum CodingKeys: String, CodingKey {
    case term, command, request, isNoOp, membership
  }

  package init(from decoder: any Decoder) throws {
    let container = try decoder.container(keyedBy: CodingKeys.self)
    term = try container.decode(Term.self, forKey: .term)
    command = try container.decode(Data.self, forKey: .command)
    request = try container.decodeIfPresent(RequestIdentity.self, forKey: .request)
    isNoOp = try container.decodeIfPresent(Bool.self, forKey: .isNoOp) ?? false
    membership = try container.decodeIfPresent(ClusterMembership.self, forKey: .membership)
  }

  package var encodedLength: Int {
    14 + command.count + (request.map { 12 + $0.client.utf8.count } ?? 0) + (membership?.encodedLength ?? 0)
  }
}
