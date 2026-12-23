# IndrasNet

## Blood

```sh
# Build with Blood 0.0.19.
blood build --release
# Check types and ownership, lint both packages, then run the tests.
blood check && blood lint src examples/workspace/src && blood test
# Run optimized tests and the worker schedules that require VM fibers.
blood test --release --skip-tag deterministic && blood test --engine vm --tag deterministic
# Run the property tests across 64 seeds.
blood test -k "verification:" --seeds 64
# Vary the schedule for long-running workers and racing claims.
blood test --engine vm -k "long attempts" -k "racing claims" --seeds 64
# Check required membership transitions and invariants.
blood test -k "coverage:"
# Explore elections, check linearizability and simulate crashes.
blood test src/verification
# Run microbenchmarks for updates, snapshot encoding and Raft.
blood bench --samples 10
# Check cluster failover, application reads, owned files, jobs and retries.
./indra demo --check
# Run a Blood client through interrupted restore, concurrent edits and job execution.
blood run workspace.main -- ./indra
# Stream 4 GiB plus one byte through the application socket. Allow 9 GiB of temporary space.
blood run --release workspace.main -- ./indra --large-media
# Run three temporary local daemons and copy the printed export into another terminal.
./indra demo
# Inspect voters, services and application state in the second terminal.
./indra monitor --json
./indra discovery
# Receipts retain up to 4096 requests within a 16 MiB budget, always keeping the newest.
./indra store put greeting hello --request-id welcome
./indra store get greeting
# Read up to 100 keys together, or scan a half-open key range.
./indra store values '["greeting","missing"]'
./indra store scan g h 20
# Use consecutive sequence numbers starting at 1 to prevent replay after receipt eviction.
./indra store put greeting hello --session demo-client --sequence 1
# Limit simultaneous packing leases.
./indra jobs limit pack 2 --request-id pack-limit
# Enqueue an order and run a worker on it.
./indra pack 42 books
./indra worker --once --name alpha --slots 2
./indra jobs show 42
# List failed jobs in the packing queue.
./indra jobs dead --queue pack
# Upload a file, verify a shared download and save a replicated blob.
./indra setu send README.md --peer beta
./indra setu get README.md --peer beta --output /tmp/indra-readme
./indra blob put README.md --copies 2
# Use a fresh shell and new directories on trusted loopback only. TCP is unauthenticated.
./indra init --store-id local --replica-directory "$HOME/.local/state/indra-blood/alpha" --blob-directory "$HOME/.local/state/indra-blood/blobs" --name alpha
# Place the optional application socket in a private directory outside all service roots.
mkdir -p -m 700 "$HOME/.local/state/indra-blood/run"
./indra daemon --application-socket "$HOME/.local/state/indra-blood/run/app.sock"
# Start a second replica in another terminal.
./indra init --config /tmp/beta.json --store-id local --replica-directory "$HOME/.local/state/indra-blood/beta" --port 7332 --name beta --replica-startup join --bootstrap-node 127.0.0.1:7331
./indra daemon --config /tmp/beta.json
# Admit the replica from a third terminal.
./indra store add-node 127.0.0.1:7332 --request-id admit-beta
# Start a leadership election on a caught-up voter.
./indra store transfer 127.0.0.1:7332
# Remove one or more voters in a single change.
./indra store drop-node 127.0.0.1:7332 --request-id remove-beta
```
