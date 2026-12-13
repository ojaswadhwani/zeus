# Zeus 1.0 readiness

The initial stable deployment profile is Linux x86-64 on local SSDs that honor sync. The replicated profile uses three fixed voters, mutual TLS, quorum-durable writes, and bounded state. The current 16 MiB snapshot and restore limit includes retry records and metadata. Snapshot creation and Raft log compaction pause above that limit. Stable release needs a tested capacity envelope that leaves space for snapshot metadata, retries, and temporary compaction files.

## Compatibility proposal

- Preserve the documented public Rust storage API in 1.x. See the [embedded recovery contract](adr/0001-write-durability.md).
- Keep 1.x stores and checkpoints readable by later supported 1.x releases. Apply the same rule to replicated backups. Verify forward upgrades from each source version named in the release notes. See the [live store format](adr/0005-live-sorted-base.md) and [backup and restore procedure](backup-restore.md).
- Preserve the documented client protocol and its durability, retry, and read semantics across 1.x. Use the same server release on all voters and perform upgrades with a full-cluster stop. See the [replication contract](adr/0006-replication-contract.md).
- Rehearse the offline upgrade from beta.2. Retain complete cold copies of every voter directory for pre-write rollback. After accepting writes on the candidate, recover using the candidate binary and current directories.

## Upgrade rehearsal

Use a verified `v0.3.0-beta.2` Linux archive or build that tag with its pinned toolchain. Point `ZEUS_BETA_BIN` at the extracted or built `zeus-node`. To rehearse with a packaged candidate, also point `ZEUS_CANDIDATE_BIN` at its extracted `zeus-node`.

```sh
cargo test --locked --release --features replication --test node_server \
  offline_beta_upgrade_preserves_state_and_allows_prewrite_rollback -- --ignored
```

The rehearsal starts from a beta cluster with a persisted snapshot and a committed log suffix. It opens the original directories with the candidate, boots the source binary from cold copies, and then restarts the candidate after accepting a new write. It checks the overwrite, deletion, and retry results. Run the documented [backup restore](backup-restore.md) and [certificate rotation](certificate-rotation.md) exercises for the chosen release candidate as well.

On December 3, 2026, the Linux x86-64 working-tree build passed 25 release-mode tests, including backup restore and certificate rotation. The offline upgrade rehearsal from the published beta.2 also passed against the working-tree binary and against the binary extracted from a local Linux archive. The archive passed checksum, dependency inventory, and CLI smoke checks. It used the source tree's beta.2 version string and serves as local verification evidence.

## Sustained overwrite check

```sh
TMPDIR=/path/on/deployment/filesystem ZEUS_SOAK_OPERATIONS=4096 \
  cargo test --locked --release --features replication --test node_server \
  replicated_overwrite_soak -- --ignored --nocapture
```

The check starts three processes on loopback, repeatedly overwrites a 12 KiB value, and measures completed writes per second, client p99 latency, and the leader's state-machine file size. Each measurement includes a CLI process, TLS handshake, and quorum commit. It checks the file size and verifies the final value after a cluster restart. Increase the operation count for a longer run. Voters compact their state-machine file after snapshot creation when the file exceeds about twice the live size plus 1 MiB. Compaction runs synchronously and needs room for the replacement file.

The candidate passed 4,096 overwrites at 53.73 writes/s with 39.06 ms client p99 on a single Intel Core i7-12700H host with ext4 over local NVMe, Linux 7.0.0-44-generic, and Rust 1.89.0. The leader's state-machine file ended at 50,293 bytes and the final value survived restart. This run used one client and one repeatedly overwritten key.

The December 3 working-tree build passed the same check on that host with `ZEUS_SOAK_OPERATIONS=16384`. It sustained **54.27 writes/s** with **38.01 ms client p99**. The leader's state-machine file ended at **50,293 bytes**, and the test verified the final value after a full cluster restart.

## Embedded workload above the memory limit

On the same host, the December 3 working-tree build exercised 2,048 eight-byte keys with 128 KiB values. The 256 MiB value payload ran under a 128 MiB Linux cgroup memory limit with swap disabled. The embedded benchmark used one thread and synced each write.

| Workload | Operations/s | p50 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: |
| Writes | 227.85 | 4.5410 | 5.6008 |
| Point reads | 1,502.68 | 0.6098 | 2.0568 |
| Mixed (90% reads, 10% overwrites) | 705.73 | 1.0931 | 4.9293 |

The initial reopen took 1,051.84 ms. Compaction took 2,164.85 ms and the compacted store reopened in 527.02 ms. The benchmark reported 1.909× engine write amplification and about 3 MiB process RSS after reopen.

Reproduce on a Linux system with a user systemd session and a fresh path on the deployment filesystem.

```sh
cargo build --locked --release --example baseline
systemd-run --user --scope -p MemoryMax=128M -p MemorySwapMax=0 \
  "$PWD/target/release/examples/baseline" /path/on/deployment/filesystem/baseline.wal 2048 131072
```

## Three-host performance run

Start three voters on separate hosts with fresh data directories using the [replication quickstart](replication-quickstart.md). Run the benchmark from a client host with Python 3, the candidate `zeus-node` binary, the cluster CA, and a fresh client certificate for each run. The runner starts its sequence numbers at 1 and leaves its benchmark keys in the dedicated cluster. Use fresh voter directories for each measured run.

```sh
python3 scripts/benchmark-replicated.py \
  --binary ./zeus-node --ca ca.pem --cert benchmark.pem --key benchmark.key \
  --keys 128 --value-bytes 4096 --operations 4096 \
  192.0.2.11:7101 192.0.2.12:7102 192.0.2.13:7103 > benchmark.jsonl
```

Replace the example addresses with reachable voter endpoints. The runner seeds the dataset, then measures serial overwrites, point reads, and a mix of 90% reads and 10% overwrites. Each operation uses a new CLI process and TLS connection. The JSON Lines output includes phase throughput, p50 and p99 latency, voter progress before and after the workload, and the time from a final acknowledged write until all three voters report applying its index. This last measurement includes metrics polling and describes a healthy cluster. Measure recovery of a stopped follower separately. Keep the report only if the runner exits successfully. Record host and network details alongside it.

### AWS Sydney baseline for 0.3.0-beta.2

On December 3, 2026, the published Linux x86-64 `zeus-node 0.3.0-beta.2` ran on three `t3.small` voters and one `t3.small` client in a single subnet and Availability Zone in Sydney (`ap-southeast-2`). The hosts used Ubuntu 24.04 LTS, and the client reported Linux `7.0.0-1018-aws`, Intel Xeon Platinum 8259CL, and ext4. Each instance had a 20 GiB encrypted gp3 root volume provisioned at 3,000 IOPS and 125 MiB/s. The release tag pins Rust 1.89.0. The voters and client exchanged Zeus traffic over private IPv4 with mutual TLS, and writes used quorum durability. Administration used an EC2 Instance Connect Endpoint after direct SSH timed out.

The run used the command above with 128 keys, 4 KiB values (512 KiB of live value payload), and 4,096 operations per phase from one serial client.

| Workload | Operations/s | p50 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: |
| Overwrites | 43.31 | 20.017 | 58.715 |
| Point reads | 139.60 | 7.036 | 9.665 |
| Mixed (90% reads, 10% overwrites) | 107.00 | 7.095 | 32.471 |

The final acknowledged write reached applied index 4636 on all three healthy voters within 15.611 ms of acknowledgement, including metrics polling. All three voters reported `snapshot_limit_blocked=0` at the end of the workload.

For the failover check, write a separate key with a fresh client certificate, wait for acknowledgement, and stop the leader with `SIGKILL`. Find a new leader with `ready` and read back the acknowledged value. Write a second value, record the new leader's applied index, restart the old leader with its original data directory, and poll until it applies through that index. The Sydney run confirmed the acknowledged value after **19.150 s** and observed the restarted voter catch up to index 4639 after **10.037 s**. The first interval starts before the remote kill and ends after the successful read. The second starts before the remote restart and ends at the first qualifying metrics response. Both intervals include SSH and polling overhead.

To reproduce the EC2 setup, allow TCP 7400 on the voter security group from the voter and client security groups, bind each voter to its private address, and explicitly create each fresh data directory before running `zeus-node serve`. Terminate the test instances and remove the temporary endpoint, security groups, and SSH key pair after collecting the results.

Release-gate measurements still need the final candidate, the supported local-SSD profile, longer sustained runs, and larger-than-RAM coverage. Use those results to set performance budgets.

## December 3, 2026 release checkpoint

The working-tree build passed the [upgrade and restore checks](#upgrade-rehearsal), the [16,384-write soak](#sustained-overwrite-check), and the [embedded workload above the memory limit](#embedded-workload-above-the-memory-limit). The local Linux archive used the beta.2 version string and passed checksum, dependency inventory, CLI smoke, and extracted-binary upgrade checks.

The candidate's replicated soak used three processes on one local-NVMe host. The [Sydney run](#aws-sydney-baseline-for-030-beta2) used three separate EBS-backed voters and the published beta.2 binary. The three-host local-SSD run on the final candidate is pending. The embedded memory-capped result covers the embedded workload. The replicated profile still needs a measured capacity envelope under the snapshot limit.

The 1.0 release remains on hold pending candidate validation, independent review, and verification of the signed 1.0 archive. As of this checkpoint, the project has not tagged or published 1.0.

### 1.0.0-rc.1 validation

An isolated copy of the working tree built a Linux x86-64 `1.0.0-rc.1` archive with a dependency inventory and a verified SHA-256 checksum of `c32c8b2945787db3ccf37dd099dcef09dab5b2c619ece53d4e408be9e440dc78`. The archive passed CLI smoke checks. All 25 release-mode tests passed with the extracted `zeus-node` used for server and client integration tests, including backup restore and certificate rotation.

The extracted candidate passed rehearsals from `0.2.0-preview` and `0.3.0-beta.2`. Each rehearsal starts a single candidate voter on the source files, verifies that it is live and lacks quorum, kills it, and then starts all three candidate voters. It also verifies pre-write rollback from cold copies and persistence of a candidate write and its retry across restart. These runs establish tested upgrade paths for the candidate. The compatibility policy still needs release sign-off.

The initial Sydney launch was blocked by the Free Tier plan. After the account was upgraded, the same candidate archive completed the local-SSD run on December 4, 2026. Independent review and signed release provenance remain pending.

### AWS Sydney local-NVMe run for 1.0.0-rc.1

Three `i4i.large` voters and one `t3.small` client ran in a single subnet in Sydney (`ap-southeast-2`). Each voter used ext4 on its own local NVMe instance-store device (435.9 GiB), with an Intel Xeon Platinum 8375C and Linux `7.0.0-1018-aws`. The Linux x86-64 candidate was built with Rust 1.89.0. The cluster used private IPv4, mutual TLS, and quorum-durable writes. Administration used a private EC2 Instance Connect Endpoint.

The benchmark ran with `--keys 896 --value-bytes 8192 --operations 8192`. One serial client exercised 7 MiB of live value payload and opened a new CLI process and TLS connection for each operation.

| Workload | Operations/s | p50 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: |
| Overwrites | 97.75 | 5.943 | 68.626 |
| Point reads | 200.72 | 4.881 | 6.697 |
| Mixed (90% reads, 10% overwrites) | 177.13 | 4.952 | 14.917 |

All voters applied the final acknowledged write at index 9910, with healthy convergence measured at 17.724 ms including polling. All three reported `snapshot_limit_blocked=0`. The replacement leader returned the acknowledged failover probe after 16.278 s, and the original leader rejoined and applied through index 9913 after 8.932 s. Both failover measurements include SSH and polling overhead.

The 7 MiB result establishes a tested workload with snapshots active. The supported capacity envelope and regression budgets still need to account for other key sizes, retry records, and sustained traffic near the snapshot limit.

After the run, EC2 confirmed that the four instances were terminated and that the temporary boot volumes, security groups, SSH key pair, and connection endpoint were gone.

## 1.0.0 archive staging

The staged Linux x86-64 archive passed checksum, dependency inventory, and CLI smoke checks. The 25 release-mode tests passed, including backup restore and certificate rotation with the extracted `zeus-node`. The extracted binary passed interrupted-upgrade and pre-write rollback rehearsals from `0.2.0-preview` and `0.3.0-beta.2`.

The 1.0 direct upgrade scope covers those two source versions using a full-cluster stop. Preserve complete cold copies of the source voter directories for pre-write rollback. After the 1.0 cluster acknowledges a write, recover using the 1.0 binary and current directories.

The manual [stable Linux workflow](../.github/workflows/stable-linux.yml) builds the archive from the selected Git revision, runs the release suite and upgrade rehearsals, and attests the archive. A separate job downloads it and verifies its checksum, smoke tests, source revision, and signing workflow. Publication is a separate release step.

The [hosted staging run](https://github.com/ojaswadhwani/zeus/actions/runs/47145003263) signed and verified the archive from release-branch commit `584818704441b9f7ff7167df7736bbc01dbf9c8c`. The downloaded Linux archive's SHA-256 is `9cead09c0a587e5794c15108c5fe7224ead9517514e2a07b00d493e98784e95a`. GitHub's verification job and a local check both passed. The hosted and local builds have different binary digests.

### December 4 capacity run

The extracted `1.0.0` binary ran on the same Sydney instance and storage profile as `rc.1`. One serial client ran 4,096 operations per phase over 896 keys with 16 KiB values, for 14 MiB of live value payload. The benchmark used a dedicated test cluster and raised the runner's estimated state guard from 8 MiB to 15 MiB for this run.

| Workload | Operations/s | p50 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: |
| Overwrites | 75.06 | 5.189 | 127.409 |
| Point reads | 254.69 | 3.898 | 4.686 |
| Mixed (90% reads, 10% overwrites) | 203.86 | 3.972 | 5.500 |

All three voters applied index 5404 and kept `snapshot_limit_blocked=0`. At snapshot index 5376, each voter's on-disk snapshot file was 14,756,898 bytes, including its storage framing. Healthy convergence took 10.601 ms. The failover probe recovered the acknowledged value in 14.253 s, and the original leader caught up in 8.558 s. Both failover measurements include SSH and polling.

The initial replicated capacity envelope covers the tested workload shapes up to 896 keys and 14 MiB of live values with one active workload certificate. The 16 MiB limit applies to the complete snapshot image, including keys, retry records, and metadata. Different key distributions and more client certificates can consume the margin at a lower value payload. Monitor `snapshot_limit_blocked` on every voter and stop growing the dataset if it trips.

### Provisional regression budgets

For the two tested Sydney workload shapes, the following thresholds allow roughly 20% lower throughput and 25% higher p99 latency than the slower observations across the two runs, rounded outward. Recheck them on repeat runs before treating them as release gates.

| Workload | Minimum operations/s | Maximum p99 (ms) |
| --- | ---: | ---: |
| Overwrites | 60 | 160 |
| Point reads | 160 | 9 |
| Mixed (90% reads, 10% overwrites) | 140 | 20 |

The 14 MiB repeat with the local `1.0.0` binary produced 67.60 writes/s at 129.184 ms p99, 198.88 reads/s at 6.540 ms p99, and 157.61 mixed operations/s at 20.016 ms p99. The mixed phase exceeded its provisional p99 budget by 0.016 ms. All voters kept snapshotting and applied index 5404. Failover took 12.914 s and the restarted voter caught up in 10.035 s, including SSH and polling.

The repeat with the exact signed GitHub binary met all six thresholds at the same workload size.

| Workload | Operations/s | p50 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: |
| Overwrites | 72.94 | 5.526 | 128.768 |
| Point reads | 233.86 | 4.305 | 5.176 |
| Mixed (90% reads, 10% overwrites) | 191.91 | 4.379 | 6.005 |

All three voters applied index 5404 and reported `snapshot_limit_blocked=0`. Healthy convergence took 10.321 ms. The replacement leader served the acknowledged value after 14.745 s, and the restarted voter caught up in 8.673 s, including SSH and polling.

## Published release

[Zeus 1.0.0](https://github.com/ojaswadhwani/zeus/releases/tag/v1.0.0) shipped on December 3, 2026, for Linux x86-64. The published archive has the same SHA-256 digest as the archive verified in the hosted staging run. The release includes the embedded storage engine and the three-voter replicated server. The release notes document the two supported direct offline upgrades and link to the checksum and build provenance.

The signed artifact's passing repeat provides release evidence for the tested replicated capacity envelope. Keep the performance budgets provisional until repeat measurements establish the variability of mixed-workload p99. The memory-capped run provides larger-than-RAM coverage for the embedded workload. Repeat the recovery checks when qualifying a new release binary.
