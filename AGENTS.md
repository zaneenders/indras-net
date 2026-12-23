# Repository rules

- Until the `0.1.0` release, breaking changes are encouraged. Add backward
  compatibility, including legacy readers and data migrations, only when explicitly requested.
- Write code, tests, and scripts in Blood (`.blood`). Run scripts with `blood run path/to/script.blood`.
- No default arguments in repository code, including tests. Keep every argument
  explicit at call sites; do not hide defaults behind overloads or wrappers.
- Use `mut` for in-place updates and `move` to transfer ownership. Clone only
  when both the original and the copy are needed.
- Prefer `std.tasks` for concurrency, `std.sync` for synchronization, and
  `std.sys` and `std.path` for filesystem work.
- Keep unit tests beside the code in `*_tests.blood`. Use `src/verification`
  for system-wide properties and simulations.
- Keep documentation to commands and at most one short line explaining each command.
  Leave prose documentation to the user unless explicitly asked to write it.

## Blood workflow

- `blood guide` and `blood guide std` cover the language and standard library.
- See `~/Developer/blood/compiler` and `~/Developer/blood/std` for local sources.
- `blood check && blood lint src examples/workspace/src && blood test` checks both workspace packages.
- `blood test --engine vm --tag deterministic` runs scheduling tests that require VM fibers.
