# Durable execution benchmarks with two FoundationDB commit proxies

Aux Storage completed **19,948 three-step workflows/s** at 20,000 offered. All 1,197,464
requests succeeded. Restate previously completed 19,958/s at the same load.
The p99 latency was 236 ms for Aux Storage and 116 ms for Restate.

With eight parallel child workflows, Aux Storage reached **1,996 parent workflows/s**,
up from 1,493 in the earlier run. Restate reached 2,491/s.

## Last stage within the limits

Each cell shows **requested → completed workflows per second**. One parent and
its children count as one workflow. Only W1a and W4 were tested above 1,000/s.

| Workflow                                   | Aux Storage, this run |  Restate, previous |
| ------------------------------------------ | --------------------: | -----------------: |
| W1a · 3 sequential steps                   |    20,000 → 19,947.95 | 20,000 → 19,957.68 |
| W1b · 10 sequential steps                  |        1,000 → 996.33 |     1,000 → 996.23 |
| W2a · 3 sequential activities              |           100 → 99.57 |        100 → 99.55 |
| W2b · 10 sequential activities             |           100 → 99.57 |        100 → 99.57 |
| W3a · 8 parallel steps                     |           100 → 99.53 |        100 → 99.53 |
| W3b · 8 parallel sequences of 3 steps      |        1,000 → 996.30 |     1,000 → 996.27 |
| W4 · 8 parallel child workflows of 3 steps |      2,000 → 1,996.10 |   2,500 → 2,491.42 |

A stage passed when all scheduled requests succeeded without retries, the
application executed the expected number of steps, and each load generator
reported p99 latency at or below one second without saturating. These are
the highest passing rates tested. We skipped the ten-minute confirmation
runs, soak tests and node failures.

## Latency at 100 workflows per second

Both systems completed all 5,971 requests in each workload. The bars show
p99 latency in milliseconds. The table uses the combined latency histograms
from all three load generators.

<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 340" role="img" aria-labelledby="execution-latency" font-family="system-ui, sans-serif" font-size="13" fill="#23354a">
<title id="execution-latency">99th percentile latency in milliseconds at 100 workflows per second. Restate had lower latency on all seven workloads.</title>
<rect width="760" height="340" rx="8" fill="#f8fafc"/>
<rect x="72" y="14" width="18" height="10" fill="#1865aa"/><text x="96" y="24">Aux Storage</text>
<rect x="184" y="14" width="18" height="10" fill="#ad4c16"/><text x="208" y="24">Restate</text>
<path d="M72 38V307" stroke="#d7dee6"/><text x="72" y="327" text-anchor="middle">0</text>
<path d="M179.5 38V307" stroke="#d7dee6"/><text x="179.5" y="327" text-anchor="middle">25</text>
<path d="M287 38V307" stroke="#d7dee6"/><text x="287" y="327" text-anchor="middle">50</text>
<path d="M394.5 38V307" stroke="#d7dee6"/><text x="394.5" y="327" text-anchor="middle">75</text>
<path d="M502 38V307" stroke="#d7dee6"/><text x="502" y="327" text-anchor="middle">100</text>
<path d="M609.5 38V307" stroke="#d7dee6"/><text x="609.5" y="327" text-anchor="middle">125</text>
<path d="M717 38V307" stroke="#d7dee6"/><text x="717" y="327" text-anchor="middle">150</text>
<text x="18" y="59">W1a</text>
<rect x="72" y="42" width="87.03" height="11" fill="#1865aa"/>
<rect x="72" y="56" width="52.49" height="11" fill="#ad4c16"/>
<text x="18" y="97">W1b</text>
<rect x="72" y="80" width="160.71" height="11" fill="#1865aa"/>
<rect x="72" y="94" width="101.68" height="11" fill="#ad4c16"/>
<text x="18" y="135">W2a</text>
<rect x="72" y="118" width="200.34" height="11" fill="#1865aa"/>
<rect x="72" y="132" width="119.16" height="11" fill="#ad4c16"/>
<text x="18" y="173">W2b</text>
<rect x="72" y="156" width="527.55" height="11" fill="#1865aa"/>
<rect x="72" y="170" width="361.61" height="11" fill="#ad4c16"/>
<text x="18" y="211">W3a</text>
<rect x="72" y="194" width="63.33" height="11" fill="#1865aa"/>
<rect x="72" y="208" width="40.52" height="11" fill="#ad4c16"/>
<text x="18" y="249">W3b</text>
<rect x="72" y="232" width="100.31" height="11" fill="#1865aa"/>
<rect x="72" y="246" width="70.21" height="11" fill="#ad4c16"/>
<text x="18" y="287">W4</text>
<rect x="72" y="270" width="176.67" height="11" fill="#1865aa"/>
<rect x="72" y="284" width="113.45" height="11" fill="#ad4c16"/>
</svg>

| Workflow | Aux Storage p50 (ms) | Aux Storage p90 (ms) | Aux Storage p99 (ms) | Restate p50 (ms) | Restate p90 (ms) | Restate p99 (ms) |
| -------- | -------------------: | -------------------: | -------------------: | ---------------: | ---------------: | ---------------: |
| W1a      |                14.67 |                16.93 |                20.24 |             9.97 |            11.18 |            12.21 |
| W1b      |                29.04 |                32.40 |                37.38 |            19.82 |            21.84 |            23.65 |
| W2a      |                33.73 |                40.54 |                46.59 |            22.30 |            25.09 |            27.71 |
| W2b      |                94.59 |               110.85 |               122.69 |            64.51 |            73.53 |            84.09 |
| W3a      |                10.83 |                12.57 |                14.73 |             7.34 |             8.45 |             9.42 |
| W3b      |                17.39 |                19.77 |                23.33 |            12.60 |            14.10 |            16.33 |
| W4       |                29.79 |                35.90 |                41.09 |            21.45 |            23.81 |            26.38 |

## Where each run stopped

**Bold values** mark stages outside the limits. A dash means that rate was
not tested. Throughput counts completions during the minute. Latency includes
successful requests that finished after the minute ended.

| Workflow | Requested/s | Aux Storage completed/s | Aux Storage p99 (ms) | Restate completed/s | Restate p99 (ms) |
| -------- | ----------: | ----------------------: | -------------------: | ------------------: | ---------------: |
| W1a      |       1,000 |                  996.23 |                19.36 |              996.18 |            12.65 |
| W1a      |       3,000 |                2,998.02 |                36.70 |            2,998.20 |            14.14 |
| W1a      |       5,000 |                5,003.50 |                29.92 |            5,003.53 |            19.68 |
| W1a      |       7,500 |                7,497.33 |                33.53 |            7,497.37 |            29.82 |
| W1a      |      10,000 |                9,988.15 |                40.03 |            9,987.72 |            34.17 |
| W1a      |      15,000 |               14,964.27 |                57.34 |           14,961.43 |            50.56 |
| W1a      |      17,500 |               17,455.40 |                97.15 |                   — |                — |
| W1a      |      20,000 |               19,947.95 |               235.90 |           19,957.68 |           115.84 |
| W1b      |       1,000 |                  996.33 |                42.94 |              996.23 |            27.45 |
| W3b      |       1,000 |                  996.30 |                23.31 |              996.27 |            19.49 |
| W4       |         500 |                  501.67 |                45.63 |              501.72 |            31.09 |
| W4       |       1,000 |                  996.57 |                54.81 |              996.47 |            37.66 |
| W4       |       1,200 |                1,195.45 |                63.94 |            1,195.33 |            43.68 |
| W4       |       1,500 |                1,492.67 |                80.32 |            1,493.07 |            59.36 |
| W4       |       1,750 |                1,740.78 |               126.91 |                   — |                — |
| W4       |       2,000 |                1,996.10 |               272.38 |            1,995.98 |           114.62 |
| W4       |       2,500 |                **3.33** |       **300,154.88** |            2,491.42 |           255.23 |
| W4       |       3,000 |                       — |                    — |        **2,451.72** |    **24,363.01** |

- **Aux Storage W4 at 2,500/s.** 563 of 149,690 requests eventually succeeded. 110,375 failed and the generators dropped 38,752.
- **Restate W4 at 3,000/s.** All 179,883 requests eventually succeeded. p99 reached 24.36 seconds.

## Storage distribution

Invocation keys already place a routing hash before the versionstamp. The
benchmark used a distinct scope for each request. The 256 sampled prefixes
for invocation records and journals reached all 21 storage processes.

Aux Storage uses 4,096 wake slots to notify waiting workers. We sampled slot zero
and found no partition boundary inside the wake keys. The 256 ready-work
prefixes also mapped to a single replica pair per trial.

The table compares the two processes serving slot zero at the start of each
trial with the median of all 21. CPU and mutations/s cover the measured minute.
Peak queue is the largest sampled backlog of writes awaiting persistence,
including warm-up. The counts cover every key on each process.

| Workflow        | Storage process | Data at start (GiB) | Mutations/s |   CPU | Peak queue (MiB) |
| --------------- | --------------- | ------------------: | ----------: | ----: | ---------------: |
| W1a at 20,000/s | A port 4506     |                1.91 |      80,062 | 76.2% |              423 |
| W1a at 20,000/s | B port 4506     |                1.81 |      89,812 | 90.4% |              483 |
| W1a at 20,000/s | Median          |                1.94 |      25,638 | 60.3% |              179 |
| W4 at 2,000/s   | B port 4508     |                1.88 |      84,126 | 81.5% |              417 |
| W4 at 2,000/s   | C port 4504     |                1.80 |      85,309 | 85.4% |              438 |
| W4 at 2,000/s   | Median          |                1.89 |      29,191 | 49.6% |              189 |

At 2,500 W4 workflows/s, both processes serving slot zero reached at
least 98% of one core during warm-up. The first full admission queue appeared
about 8.6 seconds into the run.

## Workload and conditions

- **Servers.** Three EC2 availability zones in US East (N. Virginia), each with
  a `c8gd.4xlarge` server using local NVMe, a `c8g.4xlarge` application host and a
  `c8g.2xlarge` load generator. Each server allowed 16 vCPUs and 27 GiB of memory
  for Aux and FoundationDB.
- **Aux Storage.** One release process and four FoundationDB client threads per server.
  Each process allowed 1,020 active storage attempts and 1,024 waiting.
  Aux Storage had CPU weight 50 and each FoundationDB service had weight 100. These
  weights apply when processes compete for CPU.
- **FoundationDB 7.4.8.** Two replicas, seven storage processes and one log
  process per server. On server A each commit proxy, the read version proxy
  and the resolver had a separate CPU. The master and cluster controller
  ran on CPU 4, which was also available to Aux Storage, storage and log processes.
  Those processes could use CPUs 4–15 on A and all 16 CPUs on B and C.
- **Preload.** Each workload group started on a fresh database with about
  10.73 GiB of workflow history. Starting at 1,000/s on an empty database hit a
  storage server memory limit. We discarded that attempt and loaded W4 at
  250, 500 and 650/s. Before measuring, four checks five seconds apart had
  to show a healthy database, all 21 storage processes holding data and no
  queued or active transfers. Redistribution could resume during load.
