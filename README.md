# IndrasNet

## Blood

```sh
# Build with Blood 0.0.19.
blood build --release
# Check types and ownership, lint, then run the tests.
blood check && blood lint && blood test
# Exercise replication, file transfers, leader failure, retries, a packing job and restart.
./indra demo --check
# Run three temporary local daemons and copy the printed export into another terminal.
./indra demo
# Inspect voters, services and application state in the second terminal.
./indra monitor --json
./indra discovery
./indra store put greeting hello --request-id welcome
./indra store get greeting
# Enqueue an order and run a worker on it.
./indra pack 42 books
./indra worker --once --name alpha
./indra jobs show 42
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
./indra store add-node 127.0.0.1:7332
```
