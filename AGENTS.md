# Repository rules

- Use Blood (`.blood`) for code, tests, and scripts.
- Before `0.1.0`, favor breaking changes. Add backward compatibility or migrations only on request.
- Keep all arguments explicit, including in tests. Don't hide defaults in overloads or wrappers.
- Unless asked for prose, limit docs to commands and one short line per command.
- Verify with `blood check && blood lint src examples/workspace/src && blood test`.
