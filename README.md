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

## Swift local cluster demo

```sh
# Build the local cluster demo.
swift build --product IndraDemo
# Open the live dashboard. Click the controls to create jobs, scale workers, or change voters. Q quits.
.build/debug/IndraDemo
# Give alpha four concurrent packing jobs and beta one while gamma serves only Raft.
.build/debug/IndraDemo live --voter-worker alpha=4 --voter-worker beta=1
# Run headless and connect the Indra CLI using the printed INDRA_SOCKET.
.build/debug/IndraDemo start
# Add a voter that can execute two jobs concurrently, using the demo's INDRA_SOCKET.
.build/debug/IndraDemo add-voter --slots 2
```

## Swift development and daemon commands

```sh
# Run tests, including a three-voter rolling restart.
swift test
# Copy the example and set the store, node IDs, trusted build and restart commands, and SSH aliases (null for local).
cp Examples/rollout.json /tmp/fleet.json
# Build, stage, and check every configured host from a clean checkout.
swift Scripts/rollout.swift --check /tmp/fleet.json
# Restart one daemon at a time and restore the previous binary on a failed health check.
swift Scripts/rollout.swift --apply /tmp/fleet.json
# Roll from an earlier compatible build to the local build; set INDRA_UPGRADE_TARGET for a separate candidate.
INDRA_UPGRADE_CURRENT=/absolute/current/indra swift test --filter RollingUpgradeTests
# Exercise two specific builds.
INDRA_UPGRADE_CURRENT=/absolute/current/indra INDRA_UPGRADE_TARGET=/absolute/target/indra swift test --filter RollingUpgradeTests
# Run tests and report source coverage.
./Scripts/test-coverage.swift
# Generate the BTree DocC archive.
swift package generate-documentation --target BTree --symbol-graph-minimum-access-level package
# Benchmark the disk B+ tree in release mode.
swift run -c release BTreeBenchmarks
# Stress the file index with concurrent readers and a writer.
swift run -c release BTreeBenchmarks stress --write-batch-size 8
# Record a disk point-lookup CPU profile.
swift run -c release BTreeBenchmarks profile lookup --output .build/btree-lookup.swipr
# Symbolicate the CPU profile for a flame graph.
swift run -c release swipr-sample-conv --format perf-script --demangle true --output .build/btree-lookup.perf .build/btree-lookup.swipr
# Create the bootstrap replica's private directory.
mkdir -m 700 /absolute/raft
# Create services.raft with mode bootstrap and directory; add --node-id NODE_UUID to reuse an identity.
swift run indra init --store-id STORE_UUID --replica-directory /absolute/raft --replica-startup bootstrap --name alpha --listen-host 0.0.0.0 --advertised-host 192.168.1.10
# Run the foreground daemon.
swift run indra daemon
# Optionally expose only application operations in a separate directory with access limited to trusted clients.
INDRA_APPLICATION_SOCKET=/absolute/app/app.sock swift run indra daemon
# Install a staged macOS LaunchDaemon plist and archive any existing Indra LaunchAgent.
./Scripts/install-launch-daemon.swift ~/.local/state/indra/launchd/com.indras-net.indra.plist
# Inspect the system-domain Indra service.
launchctl print system/com.indras-net.indra
# Read the store ID and original bootstrap node UUID on a replica.
swift run indra store status
# Create services.raft with mode join, directory, and bootstrapNode on another machine.
mkdir -m 700 /absolute/raft
swift run indra init --store-id STORE_UUID --replica-directory /absolute/raft --replica-startup join --bootstrap-node BOOTSTRAP_UUID --name beta --listen-host 0.0.0.0 --advertised-host 192.168.1.11 --seed 192.168.1.10:7331
# Run that machine's daemon in another terminal or under launchd/systemd.
swift run indra daemon
# List cluster members and their SWIM states.
swift run indra nodes
# Retire unreachable peer IDs across the cluster without changing Raft membership.
swift run indra retire NODE_UUID [NODE_UUID ...]
# Monitor membership, probes, and builds. Press S for the selected node’s services or use --json for one snapshot.
swift run indra monitor
# Read local Setu transfers, membership telemetry and rollout health.
swift run indra monitor --json
# Show this CLI build’s commit and dirty status.
swift run indra --version
# Capture the current formats, including the last clean build before upgrade describe.
if [ "$(/path/to/current/indra --version)" = "a1fb684dea42 clean" ]; then
  printf '%s\n' '{"build":{"commit":"a1fb684dea426cd2f27e50ddfa0dddfc2a07f02b","isDirty":false},"configSchemaRevision":0,"snapshotReadVersions":[6],"snapshotWriteVersion":6}' > current-build.json
else
  /path/to/current/indra upgrade describe --json > current-build.json
fi
# Capture the target binary's formats.
/path/to/target/indra upgrade describe --json > target-build.json
# Compare formats before restart; repeat --snapshot for existing files (headers only, no integrity check).
swift run indra upgrade preflight --current current-build.json --target target-build.json --snapshot /absolute/raft/raft-snapshot-UUID --json
# Stop and back up all replicas, then migrate each schema-v3 replica before restarting the cluster.
swift run indra upgrade raft --config /absolute/indra.json
# List available services and their hosting nodes; add --json for actor addresses.
swift run indra services
# Check daemon uptime and config filesystem free space. Add --json for raw values.
swift run indra health
# Create services.raft with mode client and bootstrapNode using the replica's store identity.
swift run indra init --store-id STORE_UUID --bootstrap-node BOOTSTRAP_UUID --name client --seed 192.168.1.10:7331
# Commit a value through Raft and reuse the request ID if you retry.
swift run indra store put example value --request-id 2D1B90D8-AD1A-4CE3-BD3D-76A8A616EFF3
# Commit a JSON object as a dictionary.
swift run indra store put profile '{"name":"Zane","active":true}' --json --request-id 5C120D32-61DD-47B2-AA24-BA82396C0ADA
# Read the applied value.
swift run indra store get example
# Remove a key and reuse the request ID if you retry.
swift run indra store delete example --request-id 88F94111-19FB-4EC8-B69C-B9A1B21C186A
# Admit a replica and wait for its promotion.
swift run indra store add-node NODE_UUID --request-id ADD_REQUEST_UUID
# Replace a voter in a single joint change.
swift run indra store add-node REPLACEMENT_UUID --replace OLD_VOTER_UUID --request-id SWAP_REQUEST_UUID
# Remove a replica from the store.
swift run indra store drop-node NODE_UUID --request-id DROP_REQUEST_UUID
# List jobs in a queue or inspect a job's progress and retained attempts.
swift run indra jobs list --queue QUEUE
swift run indra jobs show JOB_UUID
# Submit a write to the current leader from any daemon.
swift run indra store put example value --request-id 509C4B05-4BFC-4D7C-99EE-D010E2163354
# Click Raft to compare replicas or Setu to see local throughput, retries and recent transfers.
swift run indra monitor
# Enable immutable blob storage on this node at its next start.
swift run indra configure --blob-directory /absolute/blobs
# Upload to two storage nodes in this store and print the SHA-256 digest and byte count.
swift run indra blob put /absolute/file --copies 2
# Download and verify the blob at an unused local path.
swift run indra blob get SHA256 --bytes BYTE_COUNT --output /absolute/destination
# Show recorded replicas, current reachability, and copy-count risks.
swift run indra blob replicas SHA256
# Rebuild missing or damaged copies from a verified peer to the catalog’s target count.
swift run indra blob repair SHA256
# Distribute a completed backup and save its reference for verified retrieval.
swift run indra blob put /absolute/backup.tar --copies 3 > backup-ref.json
# Check the impact of stopping a storage node. Pass --cursor TOKEN to continue.
swift run indra blob inventory NODE_UUID --limit 50 --json
# Limit each outgoing file or blob stream to 8 MiB/s (minimum 16384 B/s). Raft is exempt.
INDRA_SETU_BYTES_PER_SECOND=8388608 swift run indra daemon
# Enable the optional Setu shared folder at the next daemon start.
swift run indra configure --setu-directory /absolute/shared
# Send a file and print its verified receipt.
swift run indra setu send /absolute/file --peer beta
# List shared file names on a peer.
swift run indra setu list --peer beta
# Fetch a shared file to an unused local path.
swift run indra setu get filename --peer beta --output /absolute/destination
# Submit a background transfer.
swift run indra setu send /absolute/file --peer beta --no-wait --json
# Inspect recent jobs, wait for completion, or cancel a running transfer.
swift run indra setu jobs
swift run indra setu wait JOB_ID
swift run indra setu cancel JOB_ID
# Query a recent commit by its transfer ID on the receiving node.
swift run indra setu receipt TRANSFER_ID --peer beta
# Disable both file services at the next daemon start.
swift run indra configure --disable-blob --disable-setu
# Ping by node name, UUID, or host:port.
swift run indra ping beta
# Persist another seed and register with it.
swift run indra join 192.168.1.12:7331
# Replace a node's saved seed list and name.
swift run indra configure --name delta --seed 192.168.1.10:7331 --seed 192.168.1.11:7331
# Validate a staged config read-only, without starting a daemon or creating service directories.
swift run indra config check --config /absolute/staged/config.json
# Clear its saved seed list; configure reports whether this edit needs reload, restart, or no action.
swift run indra configure --clear-seeds
# Inspect membership and configuration errors as JSON.
swift run indra status --json
# Reload the node name and seeds. Service, control socket, and transport changes require a restart.
swift run indra reload
# Configure a client with its own control socket and SWIM timings.
swift run indra init --config /absolute/path/config.json --store-id STORE_UUID --bootstrap-node BOOTSTRAP_UUID --socket /absolute/private/run/control.sock --probe-interval-milliseconds 3000 --request-timeout-milliseconds 2000
# Start the node using its saved configuration.
swift run indra daemon --config /absolute/path/config.json
# Select that daemon from the CLI; INDRA_SOCKET also sets the socket path.
swift run indra nodes --socket /absolute/private/run/control.sock
# Build static Linux x86-64 with Swift 6.4.2 and its matching Static Linux SDK.
swift build -c release --product indra --swift-sdk swift-6.4.2-RELEASE_static-linux-0.1.0 --triple x86_64-swift-linux-musl --static-swift-stdlib
# Cross-compile for the Pi 4 using the installed Cortex SDK.
swift build -c release --product indra --swift-sdk swift-6.4.2-RELEASE_static-linux-0.1.0_cortex-a53 --triple aarch64-swift-linux-musl --static-swift-stdlib \
  -Xcc -march=armv8-a+nocrypto -Xcxx -march=armv8-a+nocrypto
```
