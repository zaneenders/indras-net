# IndrasNet

## Blood

```sh
blood pkg lock  # Refresh dependencies after changing Blood versions.
blood build --release cli.main -o ./indra
# Check types and ownership, lint both packages, then run the tests.
blood check && blood lint src examples/workspace/src && blood test
# Inspect the five provider services and their typed operations.
blood show --sig indra.Store 'indra.Store.*' indra.Jobs 'indra.Jobs.*' indra.Blobs 'indra.Blobs.*' indra.Discovery indra.Cluster 'indra.Cluster.*'
# Inspect the namespaced Objects layer over Store and owned blobs.
blood show indra.Objects indra.ObjectStore indra.ObjectRef indra.ObjectError indra.ObjectSweep
# Exercise publication, replica repair, interrupted uploads and cleanup.
blood test -k 'objects:'
# Inspect the providers and the single-node configuration.
blood show indra.Remote indra.Memory indra.Embedded indra.EmbeddedConfig
# Exercise Memory and Embedded with workspace operations and recovery tests.
blood test -k 'services:'
# Read up to 1,024 keys at one generation with an explicit key and value byte budget.
blood show indra.Store.snapshot indra.Client.snapshot indra.StateError
# Check for mixed revisions, byte limits and lost quorums during grouped reads.
blood test -k 'snapshot reads:' -k 'reads: batch'
# Run optimized tests and the worker schedules that require VM fibers.
blood test --release --skip-tag deterministic && blood test --engine vm --tag deterministic
# Run all seeded tests, including VM worker schedules, across 64 seeds.
blood test --seeds 64
# Exercise delayed grants, lost replies, leader changes and receipt eviction.
blood test -k "verification: lease" -k "verification: evicted" --seeds 128
# Vary worker scheduling, claim races and lost completion replies.
blood test --engine vm -k "long attempts" -k "racing claims" -k "lost atomic finish" --seeds 64
# Check required membership transitions and invariants.
blood test -k "coverage:"
# Explore elections, check linearizability and simulate crashes.
blood test src/verification
# Run microbenchmarks for updates, snapshot encoding and Raft.
blood bench --samples 10
# Check cluster failover, application reads, replicated objects, jobs and retries.
./indra demo --check
# Replace a voter on another loopback IP and verify every original media copy.
./indra demo --check-handoff
# Run the workspace through Remote and resume a saved job after daemon restart.
blood run workspace.main -- ./indra
# Stream 4 GiB plus one byte through the application socket. Allow 9 GiB of quota in TMPDIR.
TMPDIR="$HOME/.cache" blood run --release workspace.main -- ./indra --large-media
# Run three temporary local daemons and copy the printed export into another terminal.
./indra demo
# Inspect voters, services and application state in the second terminal.
./indra monitor --json
./indra discovery
# Reuse the same request ID to recover the original result after retries or restart.
./indra store put greeting hello --request-id welcome
# Store keys can use up to 65,534 bytes.
./indra store get greeting
# Read up to 100 keys together, or scan a half-open key range.
./indra store values '["greeting","missing"]'
./indra store scan g h 20
# Use consecutive sequence numbers starting at 1 to bound stored retry history.
./indra store put greeting hello --session demo-client --sequence 1
# Limit simultaneous packing leases.
./indra jobs limit pack 2 --request-id pack-limit
# Enqueue an order and run a worker on it.
./indra pack 42 books
./indra worker --once --name alpha --slots 2
./indra jobs show 42
# List failed jobs in the packing queue.
./indra jobs dead --queue pack
# Prune a terminal job after one attempt, retaining its ID and status.
./indra jobs prune 42 1 --request-id prune-42
# Upload a file, verify a shared download and save a replicated blob.
./indra setu send README.md --peer beta
./indra setu get README.md --peer beta --output /tmp/indra-readme
./indra blob put README.md --copies 2
# Use a fresh shell and new directories on trusted loopback only. TCP is unauthenticated.
./indra init --store-id local --replica-directory "$HOME/.local/state/indra-blood/alpha" --blob-directory "$HOME/.local/state/indra-blood/blobs" --name alpha
# Place the optional application socket in a private directory outside all service roots.
mkdir -p -m 700 "$HOME/.local/state/indra-blood/run"
./indra daemon --application-socket "$HOME/.local/state/indra-blood/run/app.sock"
# Restrict TCP callers to exact IPv4 peers, including self, on a trusted encrypted network.
./indra daemon --config "$PRIVATE_NODE" --accept-from "$SELF_IPV4,$PEER_IPV4,$CLIENT_IPV4"
# Start a second replica in another terminal.
./indra init --config /tmp/beta.json --store-id local --replica-directory "$HOME/.local/state/indra-blood/beta" --port 7332 --name beta --replica-startup join --bootstrap-node 127.0.0.1:7331
./indra daemon --config /tmp/beta.json
# Admit the replica from a third terminal.
./indra store add-node 127.0.0.1:7332 --request-id admit-beta
# Start a leadership election on a caught-up voter.
./indra store transfer 127.0.0.1:7332
# Remove one or more voters in a single change.
./indra store drop-node 127.0.0.1:7332 --request-id remove-beta
# Compact and verify the local KV database with its daemon stopped.
./indra storage compact
```

## Move owned storage to a replacement voter

```sh
# Record the original disk ID before stopping the old daemon.
disk=$(./indra storage identity --config "$old_config")
# Initialize a fresh join replica with a new address, separate Raft directory and the same blob directory.
./indra init --config "$new_config" --replica-startup join --bootstrap-node "$survivor" --store-id "$store" --replica-directory "$new_directory" --listen-host "$new_ip" --port "$port" --blob-directory "$blobs"
# With both storage daemons stopped, transfer ownership without rewriting data files.
./indra storage handoff --from-config "$old_config" --storage-id "$disk" --config "$new_config"
# Start the replacement with the updated private-network allowlist.
./indra daemon --config "$new_config" --accept-from "$allowed_ips"
# Replace the original voter from a surviving cluster member.
./indra store add-node "$new_ip:$port" --replace "$old_ip:$port" --request-id "$request_id" --endpoint "$survivor"
```

## Offline KV release gate

```sh
# Use trusted absolute paths on each target. Stage indra, migrate, probe and matching lib/{loader,libc.so.6}.
(cd migrate/gate && blood check && blood lint src && blood test && blood build --offline --opt 1 -o "$candidate/gate")
# Check the last deployed release before publishing. Each archive must include SHA256SUMS.
cmp "$prior/tools/indra" "$deployed_indra" && (cd "$prior" && sha256sum --quiet -c SHA256SUMS)
"$candidate/gate" "$prior" "$candidate" "$source_sst" "$target_sst"
# Recheck and publish a fresh successor bundle only after the offline migration tests pass.
"$candidate/gate" "$prior" "$candidate" "$source_sst" "$target_sst" --publish "$new_archive"
(cd "$new_archive" && sha256sum --quiet -c SHA256SUMS)
# Rehearse on each closed replica copy before cutover.
cat KV-MIGRATION.md
```

## Blood Raft integration

```sh
# From the Indra root, stage both working trees in an isolated workspace.
work=$(mktemp -d) && cp -R examples/raft/. "$work/" && mkdir "$work/indra" "$work/raft"
cp -R package.blood src "$work/indra/" && cp -R ../blood-raft/package.blood ../blood-raft/src "$work/raft/"
# Exercise Indra edits, reads, failover and snapshot recovery on blood-raft.
(cd "$work" && blood pkg lock && blood check && blood lint src && blood test -k 'workspace raft:')
```
