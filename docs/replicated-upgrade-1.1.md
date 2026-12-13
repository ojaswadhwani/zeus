# Upgrade a replicated cluster from Zeus 1.0.0 to 1.1.0

This procedure applies to the Linux x86-64 release and its three fixed voters. Use the same voter IDs, data directories, endpoints, and certificates throughout the upgrade. Schedule a full-cluster stop and keep client writes paused during verification.

1. Verify the release archive against its published SHA-256 checksum and build provenance. Extract it and confirm `zeus-node --version` reports `1.1.0`.
2. Pause client mutations and resolve pending writes using their original sequences. Confirm a quorum read on the leader. Stop all three voters and keep a complete cold copy of each voter directory, including its Raft store, state-machine store, and snapshot sidecars. Record the matching 1.0.0 binary and voter configuration.
3. Start all three voters with the 1.1.0 binary and their original data directories. Keep the default 16 MiB snapshot limit during cutover. Wait for `ready` to succeed on the leader, then read known present and deleted keys and check that all voters apply through the leader's commit index. Keep writes paused until those checks pass.
4. Resume normal client traffic. Continue the existing mutation sequences for the same client certificates. Enable conditional writes and the reusable Rust client after all voters have upgraded. To change the snapshot limit later, follow the full-cluster restart procedure in the [replication quickstart](replication-quickstart.md#snapshot-capacity).

If you stop before 1.1.0 accepts any client mutation, roll back by stopping all voters and restarting 1.0.0 from the matching cold copies. Keep the attempted upgrade directories available for diagnosis. Once 1.1.0 accepts a client mutation, use the 1.1.0 binary and current directories for recovery. Restoring the pre-upgrade copies at that point would lose acknowledged changes.
