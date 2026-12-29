# Personal clusters

```sh
# Verify enrollment on two temporary loopback nodes.
./indra demo --check-devices
# Inspect current voter, storage, recent worker and nonvoting client roles.
./indra monitor --json
# Inspect the typed resource and role APIs.
blood show indra.Resources indra.Submission indra.Worker indra.WorkerPresence indra.NodeRoles
```

## Device enrollment

```sh
# Use fresh private paths on each machine and a trusted encrypted network for all RPCs.
umask 077
mkdir -p "$HOME/.local/state/indra"
export INDRA_CONFIG="$HOME/.local/state/indra/node.json"
# Create a private Ed25519 seed next to the config and exchange only the printed public key.
./indra device create
# Verify each public key independently before enrolling it.
./indra device public
# Set A and B to the tunnel IPv4 addresses and KA and KB to the verified public keys.
registry="$HOME/.local/state/indra/devices.json"
# Save the same endpoint-to-key registry on both machines.
printf '{"%s:7331":"%s","%s:7331":"%s"}\n' "$A" "$KA" "$B" "$KB" > "$registry"
# Initialize the first voter on A.
./indra init --store-id home --name alpha --listen-host "$A" --replica-directory "$HOME/.local/state/indra/raft"
# Start A, then run this same command on B after initializing it.
./indra daemon --devices "$registry" --accept-from "$A,$B"
# On B, verify A during initialization and offer blob storage.
./indra init --store-id home --name beta --listen-host "$B" --replica-startup join --bootstrap-node "$A:7331" --bootstrap-key "$KA" --replica-directory "$HOME/.local/state/indra/raft" --blob-directory "$HOME/.local/state/indra/blobs"
# On A, verify B before admitting it. Two voters need both online.
./indra store add-node "$B:7331" --request-id admit-beta
# Remove B while both voters are reachable, then remove its key and restart remaining voters.
./indra store drop-node "$B:7331" --request-id retire-beta
# Block retired devices at the tunnel and update --accept-from too. Enrollment keys only protect bootstrap and voter admission.
./indra daemon --devices "$registry" --accept-from "$A"
```

## Worker placement

```sh
# On a separate machine, use client mode to run workers without a vote. Enroll its tunnel IP in the source lists.
./indra init --store-id home --name laptop --listen-host "$C" --replica-startup client --bootstrap-node "$A:7331" --bootstrap-key "$KA"
# Start the client daemon on C.
./indra daemon --accept-from "$A,$B,$C"
# Request two cores, 1 GiB and AC power for the sample job.
./indra pack order-1 books --requires '{"cores":2,"memory_mib":1024,"features":["ac-power"]}'
# Advertise a budget per slot. Values are self-reported and the host enforces resource limits.
./indra worker --name laptop --slots 1 --once --capacity '{"cores":2,"memory_mib":2048,"features":["ac-power","arch:x86_64"]}'
# Inspect the attempt and result.
./indra jobs show order-1
```
