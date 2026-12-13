# Zeus release plan

**Status** — Proposed. Versions mark readiness gates. Schedule dates after the first recovery prototype establishes an implementation baseline. The initial deployment target is Linux x86-64 on local SSD storage.

## Release milestones

| Version | Scope | Exit criteria |
| --- | --- | --- |
| 0.1 Embedded alpha | Rust library with byte-string keys and values, get, put, delete, ordered scans, and atomic batches. Use a versioned, checksummed write-ahead log, an in-memory sorted key index, disk-backed values, and manual compaction into an immutable sorted base with an append-only log tail. | Acknowledged batches survive the documented crash model. Recovery exposes no partial batch. Exercise torn log tails, interrupted compaction, corruption, and disk-full behavior. Publish an embedded example and baseline measurements. |
| 0.2 Replicated preview | One Raft group with three fixed members, quorum-durable writes, linearizable reads, snapshot transfer, authenticated connections, and documented retry semantics. | Under leader loss and network partitions, a connected majority can make progress and the minority cannot successfully commit writes or serve stale reads as linearizable. Test restart, retry, follower catch-up, and snapshot installation. Publish a three-node quickstart and the failure model. [Raft paper](https://raft.github.io/raft.pdf) |
| 0.3 Operational beta | Runtime metrics, health checks, backups, restore and certificate rotation procedures, versioned release artifacts, and a documented upgrade policy. | Restore a backup to a fresh cluster, run a supported upgrade, rotate credentials, and verify the published artifacts using the operator documentation. Publish known limits and recovery procedures. |
| 1.0 Stable | Stable documented API and explicit compatibility promises for the wire protocol, data files, and backups. Support one disk-backed deployment profile initially. | Complete a release-candidate soak with sustained writes and compaction. Verify upgrades from the declared supported versions and recovery from an interrupted upgrade. Meet the published performance budgets and complete an independent review of storage recovery and network trust boundaries. |

Sharding, cross-key transactions beyond atomic batches, SQL, and multi-region replication are later decisions. Each replica stores the full dataset in the initial cluster design.

The [replicated preview contract](adr/0006-replication-contract.md) defines the 0.2 client guarantees and failure cases for the acceptance suite.

## Proposed 1.1.0 release

Target Linux x86-64 with the existing three-voter deployment profile. Release the Rust client, replicated compare-and-swap, and disk-backed snapshot creation and chunked transfer. The snapshot limit defaults to 16 MiB and operators can opt in to a limit up to 64 MiB. Raft still holds the full image during transfer and installation. Carry forward the [1.0 compatibility commitments](stable-readiness.md#compatibility-proposal). The direct replicated upgrade to qualify for this release starts from the published 1.0.0 archive and uses a full-cluster stop.

1. Review the feature changes and the [1.0.0-to-1.1.0 upgrade procedure](replicated-upgrade-1.1.md). Run a rehearsal with the published 1.0.0 binary and extracted candidate. Verify that the candidate preserves existing values, deletions, and retry records across an interrupted upgrade and restart. Keep complete cold copies for rollback before candidate writes. After the candidate accepts writes, recover with the candidate and current directories.
2. Prepare the release revision with version 1.1.0 in the Cargo manifest and lockfile, and move the new entries into a 1.1.0 changelog section. Review the release notes for the required full-cluster upgrade before enabling conditional writes, the client sequence contract, and the memory implications of a higher snapshot limit.
3. Qualify the extracted candidate through the [stable Linux workflow](../.github/workflows/stable-linux.yml). Include the 1.0.0 upgrade rehearsal in the workflow. Verify backup and restore, persistent client sessions, conditional retries through leader failure, and follower installation of a snapshot near the 64 MiB image limit. Keep the existing preview and beta rehearsals as compatibility checks. Functional verification is the release gate. Benchmarking remains deferred.
4. Verify the staged archive's checksum, dependency inventory, and signed provenance against the exact source commit. After review, tag that commit `v1.1.0` and publish the verified archive, checksum, dependency inventory, and release notes with the source commit and provenance verification instructions.

## Performance and release evidence

The [0.1 alpha checklist](alpha-release.md) records the release gates and benchmark commands.

The [0.2 preview verification](replicated-preview-verification.md) records the clean-copy quickstart, functional tests, and local failover and catch-up timings.
The [0.2 packaging checklist](replicated-preview-release.md) describes the archive, checksum, and prerelease gates.

The [certificate rotation procedure](certificate-rotation.md) covers the offline credential cutover for the operational beta.
The [operational beta upgrade procedure](operational-beta-upgrade.md) covers the preview-to-beta upgrade and pre-write rollback rehearsal.
The [operational beta packaging procedure](operational-beta-release.md) covers the archive, dependency inventory and signed provenance.
The [1.0 readiness checklist](stable-readiness.md) records the proposed compatibility scope and how to run the upgrade and overwrite checks.
The [AWS Sydney baseline](stable-readiness.md#aws-sydney-baseline-for-030-beta2) records the three-voter workload and failover results for the published `0.3.0-beta.2` binary.
The [December 3 release checkpoint](stable-readiness.md#december-3-2026-release-checkpoint) records local candidate validation, archive verification, and the remaining 1.0 gates.
The [December 4 AWS Sydney local-NVMe run](stable-readiness.md#aws-sydney-local-nvme-run-for-100-rc1) records the three-voter performance and failover results for `1.0.0-rc.1`.
The [1.0.0 staging results](stable-readiness.md#100-archive-staging) record archive verification, the 14 MiB capacity run, and provisional regression budgets.

Publish hardware, operating system, Rust version, dataset size, key and value sizes, concurrency, and durability settings with each benchmark. Include sustained read, write, and mixed workloads with a dataset larger than RAM. Record throughput, p50 and p99 latency, idle and peak RSS, write amplification, and restart time. For clustered releases, also measure failover time and follower catch-up. Set regression budgets from the alpha baseline before using them as release gates.

Before the first public tag, choose and add an open-source license, pin the Rust toolchain, and document the build from a clean checkout. For every public tag, publish release notes with supported platforms, behavior and compatibility changes, known issues, verification results, and upgrade or restore instructions as applicable. Publish checksums for shipped binaries, and make signed provenance and a dependency inventory part of the beta gate. [SLSA build and provenance specification](https://slsa.dev/spec/v1.2/)

## Documentation cadence

| When | Record |
| --- | --- |
| Before committing to a durable format, API guarantee, or security boundary | Add a short architecture decision record under `docs/adr/` with context, options, decision, consequences, and status. |
| With each behavior change | Update the affected API example, format specification, operator procedure, or security assumption in the same change. Record user-visible changes in the changelog. |
| At each release candidate | Run the quickstart and any affected upgrade and restore procedures from the written instructions. Link release notes to test and benchmark results and include reproduction instructions. |
| When a decision changes | Link to the replacement decision and update the current specification. Preserve the earlier rationale for contributors. |

Start with three decisions covering the acknowledgement and crash model, the disk format and recovery rules, and the client and peer trust boundaries.
