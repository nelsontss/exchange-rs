# Local ARM64 sizing test for T4g.small

The full production stack fit within 2 GiB for this short demo. Sustained CPU
and storage growth are the main risks for continuous operation. No AWS resources
were used.

## Results

| Metric | 2 GiB, 2 CPUs | 1.5 GiB, 0.4 CPU |
| --- | ---: | ---: |
| Seconds with bots | 157 | 121 |
| Median memory (MiB) | 866 | 899 |
| 95th percentile memory (MiB) | 946 | 933 |
| Highest one-second sample (MiB) | 961 | 940 |
| Mean CPU (cores) with bots | 0.382 | 0.387 |
| Mean CPU (cores) during probe | 0.348 | 0.389 |
| Successful HTTP book requests | 120/120 | 120/120 |
| Snapshots with both sides populated | 120/120 | 103/120 |
| Median / p95 book latency (ms) | 4.6 / 6.1 | 25.3 / 97.3 |
| WebSocket book deltas | 7,734 | 6,703 |
| WebSocket trades | 145 | 69 |
| Offset gaps / disconnects | 0 / 0 | 0 / 0 |

The kernel recorded a **963 MiB peak** across both phases, including cache.
There were no memory limit hits, OOM kills or restarts. Kafka initialization
exited successfully. All configured health checks passed. The two CPU quotas
ran sequentially with stochastic bot traffic, so differences in trades and
book depth cannot be attributed solely to throttling.

At the end of the second phase Kafka accounted for 586 MiB, PostgreSQL 129 MiB
and identity 110 MiB, including cache. Kafka averaged 0.184 cores during this
phase, almost half the available CPU budget.

## Growth under continuous simulation

After about 279 seconds the database held 6,361 orders and 265 trades across
both symbols. Over the last 208 seconds the order and trade tables including
indexes grew from 917,504 to 2,899,968 bytes. The three Kafka topic directories
grew from 1,952 to 6,588 KiB. Checkpoints grew from 160 to 556 KiB.

A straight-line extrapolation gives roughly 0.77 GiB/day for these PostgreSQL
relations and 1.84 GiB/day for Kafka topics. Seven days at those rates would
consume about 18 GiB before accounting for the OS, images and other data.
These are early allocation rates, sensitive to segment sizes, vacuum and
workload. A 20 GiB root volume would be risky with the current defaults.

## Method

- Built the production Compose images locally from the working tree at `7646d71`. Ran Linux ARM64 containers on Docker Desktop with cgroup v2. Used a new Compose project, empty named volumes and loopback ports. Builds, the Docker daemon and host OS were outside the limit.
- Set one parent cgroup for every service, including Kafka initialization. Disabled swap. Recorded `memory.current`, `memory.peak`, `memory.stat`, `memory.events` and `cpu.stat` every second from outside the group. Memory includes charged file cache. A sleeping process kept the group alive and contributed about 4 MiB.
- Started Kafka 3.9 (256–512 MiB JVM heap), PostgreSQL 17, identity, engine, gateway, both market data services, Nginx with the UI and Caddy with local TLS. Stored checkpoints on the engine volume. Verified the terminal HTML over HTTPS.
- Registered three users and created scoped OAuth clients via the real API. Started the simulator with two spread clients and one flow client on BTC-USD and ETH-USD. Kept the default synthetic feed, timing, Kafka partitions, health checks and checkpoint interval. No external quote feeds.
- During each two-minute probe a local client fetched one book per second over HTTPS, alternating symbols, and subscribed to both books and trades over one secure WebSocket. Checked nonempty sides, message continuity and HTTP latency including JSON parsing. Queried PostgreSQL projections and checked disk usage independently.
- Reduced the live group's limits after the first probe. The second phase approximates a host with 512 MiB reserved and [T4g.small baseline CPU](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/burstable-credits-baseline-concepts.html) of 20% on each of two vCPUs. A hard CPU quota cannot emulate the AWS credit bucket, Graviton performance or EBS latency. Only the first phase includes cold startup.

## Deployment implications

- Prebuild ARM64 images in CI. The measured limit covers running containers, excluding Rust and UI compilation.
- Profile Kafka first. The broker container includes a JVM-based health command every five seconds. Test a longer interval separately before attributing the CPU cost to that command. Confirm that reduced simulator traffic still produces a useful two-sided book.
- Run a longer test with aged data, restarts and multiple clients before planning continuous operation. The [engine registry](components/engine-pod.md) keeps accepted orders including terminal ones, and [checkpoint capture](../apps/engine-pod/src/engine/symbol_engine/symbol_engine.rs) copies and sorts the registry. Cost grows over time. Do not remove records without preserving ownership, replay and cancellation semantics.
- Size disk for Kafka, PostgreSQL, WAL, checkpoints, images and the host. Kafka retention is 168 hours by default. Keep replay coverage when tuning retention. Checkpoint files are replaced, so their size increase understates total bytes written.
