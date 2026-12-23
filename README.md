# IndrasNet

## Blood

```sh
# Build with Blood 0.0.19.
blood build --release
# Check types and ownership, lint, then run the tests.
blood check && blood lint && blood test
# Run the property tests across 64 seeds.
blood test -k "verification:" --seeds 64
# Check required membership transitions and invariants.
blood test -k "coverage:"
# Explore elections, check linearizability and simulate crashes.
blood test src/verification
# Run microbenchmarks for updates, snapshot encoding and Raft.
blood bench --samples 10
# Check SWIM, replication, files, failover, jobs, restart and membership retries.
./indra demo --check
# Run three temporary local daemons and copy the printed export into another terminal.
./indra demo
# Inspect voters, services and application state in the second terminal.
./indra monitor --json
./indra discovery
# Receipts retain up to 4096 requests within a 16 MiB budget, always keeping the newest.
./indra store put greeting hello --request-id welcome
./indra store get greeting
# Use consecutive sequence numbers starting at 1 to prevent replay after receipt eviction.
./indra store put greeting hello --session demo-client --sequence 1
# Limit simultaneous packing leases.
./indra jobs limit pack 2 --request-id pack-limit
# Enqueue an order and run a worker on it.
./indra pack 42 books
./indra worker --once --name alpha
./indra jobs show 42
# List failed jobs in the packing queue.
./indra jobs dead --queue pack
# Upload a file, verify a shared download and save a replicated blob.
./indra setu send README.md --peer beta
./indra setu get README.md --peer beta --output /tmp/indra-readme
./indra blob put README.md --copies 2
# Initialize a persistent node on trusted loopback only. Blood uses separate data and unauthenticated TCP.
./indra init --store-id local --replica-directory "$HOME/.local/state/indra-blood/alpha" --name alpha
./indra daemon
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
