# Repository rules

- Until the `0.1.0` release, breaking changes are encouraged. Add backward
  compatibility, including legacy readers and data migrations, only when explicitly requested.
- Write all scripts in Swift and use the `.swift` file extension.
- No default arguments in repository code, including tests. Keep every argument
  explicit at call sites; do not hide defaults behind overloads or wrappers.
- Prefer modern Swift APIs and language features over legacy `NS`-prefixed APIs
  and attributes. Do not use Dispatch APIs; use Swift concurrency for asynchronous
  work. For synchronization, prefer `import Synchronization` and its primitives,
  such as `Mutex`, over `NSLock`.
- Never use `@unchecked Sendable`; use compiler-checked `Sendable` conformance.
- Prefer SwiftNIO's `_NIOFileSystem` for asynchronous filesystem operations.
- Keep documentation to commands and at most one short line explaining each command.
  Leave prose documentation to the user unless explicitly asked to write it.
- `swift-subprocess`, `swift-collections`, `swift-nio`, `swift-configuration`,
  `swift-argument-parser`, and `swift-algorithms` are free to use when needed.
- Swift compiler source is available at `~/Developer/swift-project` when needed.
