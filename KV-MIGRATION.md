# Forward-only KV migration release policy

This is a plan for offline migrations of one closed Indra replica. Treat every Blood compiler, standard library, KV or Indra storage change as potentially breaking. The current runtime only opens its own format.

**Block cutover unless the exact last deployed release has a tested forward path to the candidate and the candidate has a working exporter archived for its own successor.** Apply this gate to every deployed source still in use, including skipped releases. A successful build or an empty database test is insufficient.

## 1. Preserve the ability to export

Before every upgrade, retrieve the deployed release bundle from durable storage and run its exporter offline on a disposable fixture. Before approving the candidate, build, archive and exercise the same bundle for it.

* Keep the working exporter executable for each required architecture, its runtime libraries, an offline runnable environment or VM image, invocation instructions and a known-good input with expected output digest. Test the restored bundle on a clean local runner without a network, compiler or package cache. Record the runner and architecture tested.
* Archive exact compiler and standard library binaries and sources, KV and Indra revisions, dependency source archives, lockfiles, build flags, target ABI and cryptographic hashes. Keep immutable copies outside the development machine and verify hashes on retrieval. A future compiler may reject old source, and a tag or lockfile alone cannot run an export.
* Record the format of CURRENT, manifest, WAL segments and frames, SST, filter hash and seed, blob segments, checksum algorithms, Indra replica schema and supported interchange versions. Include the database layout, file identification rules and exporter binary digest. Associate this inventory with the actual deployed build.
* Retain each bundle while any replica or restorable backup depends on it. If an exporter is missing, reconstruct it in the matching archived environment and validate it against authentic data before proceeding. If that fails, stay on the source release.

## 2. Establish the v3 to v4 path

| Role | Indra revision | Blood toolchain and KV revision | Locked KV hash prefix | SST |
| --- | --- | --- | --- | --- |
| Export | 33d0b7a with e9c56b4 lock | v0.0.23 / f3fc22cb | dedd98c6 | 3 |
| Import | 33d0b7a | v0.0.26 / 5e39bf1d | dd542953 | 4 |

Use the lockfiles in migrate/fixture and migrate respectively and verify the full hashes. The released v4 opener reported `kv.Error.Corrupt` on an authentic v3 fixture. The Bloom filter uses the same seed but the standard library's wyhash changed. For `alpha` the pinned hash changed from 8348195022979624298 to 8378316012687753714. Relabeling the footer can cause false misses. Let the v4 writer rebuild tables, filters and blob pointers from logical bytes.

## 3. Identify the source before opening it

Require an offline replica and exclusive access through the existing replica lock. Run a read-only probe before any database open, initialization, repair, truncation or cleanup. Read CURRENT and its selected manifest, enumerate referenced files and report unexpected artifacts separately. Validate bounded lengths, magic, version fields and their enclosing checksums against the inventory.

For these two SST releases, read the final 104 bytes. Check the B2SST01 magic including its trailing zero and the little-endian XXH64 at offset 64 over bytes 0–63 with seed zero. Read the little-endian u32 version at offset 8. Inspect every table. Full file seals and manifest agreement are still required during verification.

* Report a recognized envelope with an unsupported version as unsupported. Report damaged known structures or failed checksums as corruption. Report missing provenance, unreadable files and unrecognized layouts separately. Include the path and observed version where available.
* Stop on mixed formats, unknown versions, conflicting inventories or damage. Never select a reader by trying writable opens. For a WAL-only database, require a matching release inventory and verified manifest and WAL. An absent database is not an empty database.
* If the verified active generation already matches the destination, report completion without rewriting it. Otherwise require the validated source-to-target entry in the release test matrix.

## 4. Export a versioned logical stream

Preserve the original closed replica and its file inventory. Make an independent private copy with no mutable hard links. Open only this copy with the matching old exporter because ordinary KV open can replay and truncate WAL or sweep files. Reject unexpected recovery, torn tails or integrity failures pending a separate recovery decision. Run full source verification, including table seals, WAL sequence and frame checks, blob checksums and the Indra ownership marker.

Define interchange v1 independently of the physical KV release. All integers are unsigned little-endian. Use a fixed magic, u32 interchange version and length-prefixed metadata containing source release, schema, format inventory digest and source snapshot identity. Encode each live record in strictly increasing bytewise key order as a record tag, u64 key length, u64 value length, raw key, raw value and SHA-256 of the framed record. End with a distinct trailer tag, u64 record count, u64 total payload bytes and SHA-256 of the preceding stream including trailer tag and totals. Require EOF. Reject overflow, unsupported versions, duplicate keys, invalid lengths, truncation or trailing bytes. Stream bounded chunks and enforce the destination's limits before allocation.

Export the complete logical view after WAL replay. Include binary and empty values, ownership `!`, applied head `H`, rows, indexes, sessions, jobs, receipts, catalog and unknown key families. Resolve KV blobs to value bytes. Preserve external blob references exactly and verify referenced local content against its recorded digest. Inventory journal, checkpoints, identity and external storage separately and leave them in place. Deleted keys stay absent. Physical sequence numbers, obsolete versions and engine pointers do not cross the boundary.

Sync and atomically publish the completed private export and its checksummed inventory. Preserve the ability to read v1 in migration tools. If interchange or application schema changes, version the transform separately and validate it with golden input and expected output. Require a tested chain of offline converters if a direct path is unavailable.

## 5. Import and prove equivalence

Create a fresh private sibling of `state.kv` on the same filesystem after checking capacity for the original, working copy, stream, target and temporary files. Use only the candidate writer. Validate the stream and write bounded batches. Reject any failed write or malformed record. Flush, sync, close and reopen with the exact candidate build. Confirm all generated tables are v4 for this transition and run full KV integrity checks.

Compare the reopened ordered scan with the export record by record, including exact key and value bytes, counts, totals and recomputed digest. Check each point lookup against the same value to exercise filters and blob resolution. Reject missing or extra rows. For a schema transform compare against its independently specified expected output. Verify Indra ownership, applied index, journal and checkpoint agreement, indexes, receipts and external references. Exercise recovery and writes on a disposable clone of the result. Record source and target identities, tool hashes, verification results and digests in a durable receipt.

## 6. Activate once and recover interruptions

Hold exclusive access throughout. Recheck the source inventory before switching. Sync staged files and directories, persist a checksummed verified intent containing both generation identities and the export digest, and sync the parent. Atomically exchange the sibling directories and sync their parent again. Keep the original under its retained name. Require a filesystem with tested durable atomic exchange semantics. Block cutover if those guarantees are unavailable.

* Before exchange, the original remains authoritative. Discard only identified, incomplete staging output and retry from a verified export for the unchanged source.
* After an interruption, compare generation identities and checksums with the durable intent before opening either database. If the original is active, reverify before retrying. If the target is active, verify and finalize without exchanging again. Stop on ambiguous or missing state. Never initialize a replacement.
* Before any new writes, failed validation permits an atomic exchange back to the retained original with the matching old release. After new writes, reverting would lose state. Stop and require a separately validated recovery path. Never run a reverse format conversion.

## 7. Required release evidence

Run locally on disposable data for every candidate. Keep test inputs, exact commands, binary hashes, results and failure diagnostics with the release matrix.

1. Produce authentic fixtures with the last deployed binary and locked toolchain. Cover empty and WAL-only stores, multiple SSTs, overwrites and tombstones after flush, blobs, binary keys, projections and a recovered replica. Keep an independent expected logical inventory. For v3 to v4 retain the released opener failure as a regression control.
2. Restore the archived exporter in isolation, export, import, verify, reopen, query, write, flush and reopen again. Exercise an already-current database and repeat the completed migration without changes. Confirm the original file hashes are unchanged.
3. Verify refusal for mixed or future versions with valid header checksums, damaged seals, WAL or blob damage, missing files, changed source, malformed streams, missing exporter, wrong binary and unsupported schema. Assert no source mutations or cutover.
4. Inject disk-full, write and sync errors and interruption at each durable boundary, including immediately before and after exchange. Test retry, recovery, pre-write restoration and refusal to revert after writes. Require one identifiable active generation and a recoverable original.
5. Approve only the tested combination of source, exporter, interchange, importer and target build. A changed dependency or compiler invalidates the prior candidate result. No validated path means no cutover.

## 8. Linux offline commands for the first transition

Use private absolute paths and a fresh build directory. The exporter reads a disposable copy. Preserve the original, its journal, the binaries and a verified backup throughout.

```sh
set -eu
umask 077
mkdir "$build"
cp -R migrate "$build/old"
cp migrate/fixture/package.lock "$build/old/package.lock"
(cd "$build/old" && "$HOME/.blood/toolchains/v0.0.23/blood" build --opt 1 -o "$build/old-export")
(cd migrate && blood build --opt 1 -o "$build/migrate")
for tool in probe activate media; do (cd "migrate/$tool" && blood build --opt 1 -o "$build/$tool"); done
(cd migrate/fixture && "$HOME/.blood/toolchains/v0.0.23/blood" build --opt 1 -o "$build/fixture")
# Build a private recovery driver without modifying the release checkout.
git archive HEAD src cli examples workspace.blood package.blood package.lock | tar -xC "$build"
cp migrate/recovery/check.blood "$build/src/"
cp migrate/recovery/main.blood "$build/cli/src/"
(cd "$build" && blood build --opt 1 cli.main -o "$build/recover")
```

Run on an offline, exclusive replica. Set db to its directory, work to a new private directory, config to its node JSON and stage to a fresh sibling basename. Supply a verified release inventory in inventory.

```sh
mkdir "$work"
cd "$build"
./probe "$db/state.kv" 3
source_hash=$(./activate fingerprint "$db/state.kv")
cp -a "$db/state.kv" "$work/input"
test "$(./activate fingerprint "$work/input")" = "$source_hash"
{ cat "$inventory"; echo "$source_hash"; sha256sum old-export migrate "$db"/raft*.json; } > "$work/meta"
./old-export export "$work/input" "$work/v1" "$work/meta"
./old-export verify "$work/input" "$work/v1" "$work/meta"
./migrate import "$db/$stage" "$work/v1" "$work/meta"
./probe "$db/$stage" 4
./migrate export "$db/$stage" "$work/reexport" "$work/meta"
cmp "$work/v1" "$work/reexport"
# Shape Tree only. Supply the active workspace namespace and local blob root.
./media "$work/v1" "$blob_root" "$namespace"
mkdir "$work/rehearsal"
cp -a "$db/$stage" "$work/rehearsal/state.kv"
cp "$db"/raft*.json "$work/rehearsal/"
touch "$work/rehearsal/lock"
./recover "$config" "$work/rehearsal"
./migrate verify "$work/rehearsal/state.kv" "$work/v1" "$work/meta"
target_hash=$(./activate fingerprint "$db/$stage")
stream_hash=$(sha256sum "$work/v1" | cut -d' ' -f1)
# Record all three hashes and the stage name before running this gate.
./activate apply "$db" "$stage" "$source_hash" "$target_hash" "$stream_hash"
```

Repeat the identical apply command only for interrupted activation before reopening. For pre-write recovery use restore with the same arguments and the original release. Keep the receipt and retained generation. Do not start a mismatched daemon.

The first probe accepts flat databases and files up to 128 MiB each. The stream tool accepts values up to 64 MiB. WAL-only input requires external provenance. Stop on any failed check.
