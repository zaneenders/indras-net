package import NIOCore

/// A protocol-neutral binary message. Both endpoints can send frames at any time.
///
/// The transport preserves `target` and `opcode` without interpreting them. A higher
/// layer defines their meaning, payload encoding, and interface versions.
package struct Frame: Sendable, Equatable {
  package static let headerBytes = 12

  package var target: UInt32
  package var opcode: UInt32
  package var payload: ByteBuffer

  package init(target: UInt32, opcode: UInt32, payload: ByteBuffer) {
    self.target = target
    self.opcode = opcode
    self.payload = payload
  }
}

package enum FrameError: Error, Sendable, Equatable {
  case payloadLengthOverflow
  case truncatedFrame
}
