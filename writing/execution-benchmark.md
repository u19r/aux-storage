# Durable execution benchmarks for Aux and Restate

With three sequential steps, Aux completed 14,967 workflows per second in its
last passing stage and Restate completed 19,958. With eight parallel child
workflows, the rates were 1,493 and 2,491.

**Each stage measured one minute after a 30-second warm-up.** These December 2026
runs used the same EC2 setup for both systems. They did not include the
[Durable Execution Benchmarks](https://www.durable-execution-benchmarks.com/methodology)
ten-minute confirmation runs, soak tests or node failures.

## Last stage within the limits

Each cell shows **requested → completed workflows per second**. A parent and
its children count as one workflow. Only W1a and W4 were tested above 1,000/s.

| Workflow                                   | Aux with FoundationDB |            Restate |
| ------------------------------------------ | --------------------: | -----------------: |
| W1a · 3 sequential steps                   |    15,000 → 14,966.97 | 20,000 → 19,957.68 |
| W1b · 10 sequential steps                  |        1,000 → 996.45 |     1,000 → 996.23 |
| W2a · 3 sequential activities              |           100 → 99.55 |        100 → 99.55 |
| W2b · 10 sequential activities             |           100 → 99.53 |        100 → 99.57 |
| W3a · 8 parallel steps                     |           100 → 99.55 |        100 → 99.53 |
| W3b · 8 parallel sequences of 3 steps      |        1,000 → 996.25 |     1,000 → 996.27 |
| W4 · 8 parallel child workflows of 3 steps |      1,500 → 1,492.80 |   2,500 → 2,491.42 |

A stage passed when every scheduled request succeeded without retries, the
application ran the expected number of steps, and each load generator reported
p99 latency at or below one second without saturating. Restate reached the
highest W1a rate tested.

## Latency at 100 workflows per second

Both systems completed all 5,971 scheduled requests in each workload.
The bars show p99 latency in milliseconds. The table gives the median, p90
and p99 across all three load generators.

<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 340" role="img" aria-labelledby="execution-latency" font-family="system-ui, sans-serif" font-size="13" fill="#23354a">
<title id="execution-latency">99th percentile latency in milliseconds at 100 workflows per second. Restate had lower latency on all seven workloads.</title>
<rect width="760" height="340" rx="8" fill="#f8fafc"/>
<rect x="72" y="14" width="18" height="10" fill="#1865aa"/><text x="96" y="24">Aux</text>
<rect x="184" y="14" width="18" height="10" fill="#ad4c16"/><text x="208" y="24">Restate</text>
<path d="M72 38V307" stroke="#d7dee6"/><text x="72" y="327" text-anchor="middle">0</text>
<path d="M179.5 38V307" stroke="#d7dee6"/><text x="179.5" y="327" text-anchor="middle">25</text>
<path d="M287 38V307" stroke="#d7dee6"/><text x="287" y="327" text-anchor="middle">50</text>
<path d="M394.5 38V307" stroke="#d7dee6"/><text x="394.5" y="327" text-anchor="middle">75</text>
<path d="M502 38V307" stroke="#d7dee6"/><text x="502" y="327" text-anchor="middle">100</text>
<path d="M609.5 38V307" stroke="#d7dee6"/><text x="609.5" y="327" text-anchor="middle">125</text>
<path d="M717 38V307" stroke="#d7dee6"/><text x="717" y="327" text-anchor="middle">150</text>
<text x="18" y="59">W1a</text>
<rect x="72" y="42" width="92.33" height="11" fill="#1865aa"/>
<rect x="72" y="56" width="52.49" height="11" fill="#ad4c16"/>
<text x="18" y="97">W1b</text>
<rect x="72" y="80" width="214.38" height="11" fill="#1865aa"/>
<rect x="72" y="94" width="101.68" height="11" fill="#ad4c16"/>
<text x="18" y="135">W2a</text>
<rect x="72" y="118" width="221.12" height="11" fill="#1865aa"/>
<rect x="72" y="132" width="119.16" height="11" fill="#ad4c16"/>
<text x="18" y="173">W2b</text>
<rect x="72" y="156" width="596.08" height="11" fill="#1865aa"/>
<rect x="72" y="170" width="361.61" height="11" fill="#ad4c16"/>
<text x="18" y="211">W3a</text>
<rect x="72" y="194" width="69.35" height="11" fill="#1865aa"/>
<rect x="72" y="208" width="40.52" height="11" fill="#ad4c16"/>
<text x="18" y="249">W3b</text>
<rect x="72" y="232" width="108.01" height="11" fill="#1865aa"/>
<rect x="72" y="246" width="70.21" height="11" fill="#ad4c16"/>
<text x="18" y="287">W4</text>
<rect x="72" y="270" width="192.09" height="11" fill="#1865aa"/>
<rect x="72" y="284" width="113.45" height="11" fill="#ad4c16"/>
</svg>

| Workflow | Aux p50 (ms) | Aux p90 (ms) | Aux p99 (ms) | Restate p50 (ms) | Restate p90 (ms) | Restate p99 (ms) |
| -------- | -----------: | -----------: | -----------: | ---------------: | ---------------: | ---------------: |
| W1a      |        15.33 |        18.98 |        21.47 |             9.97 |            11.18 |            12.21 |
| W1b      |        30.48 |        39.90 |        49.85 |            19.82 |            21.84 |            23.65 |
| W2a      |        34.08 |        44.32 |        51.42 |            22.30 |            25.09 |            27.71 |
| W2b      |        99.65 |       126.21 |       138.62 |            64.51 |            73.53 |            84.09 |
| W3a      |        11.48 |        13.74 |        16.13 |             7.34 |             8.45 |             9.42 |
| W3b      |        18.18 |        21.71 |        25.12 |            12.60 |            14.10 |            16.33 |
| W4       |        30.96 |        39.81 |        44.67 |            21.45 |            23.81 |            26.38 |

## Where each run stopped

**Bold values** mark the first stage outside the limits. A dash means that
system had already stopped. Throughput counts completions during the measured
minute. Latency includes successful requests that finished after the minute ended.

| Workflow | Requested/s | Aux completed/s |   Aux p99 (ms) | Restate completed/s | Restate p99 (ms) |
| -------- | ----------: | --------------: | -------------: | ------------------: | ---------------: |
| W1a      |       1,000 |          996.27 |          22.08 |              996.18 |            12.65 |
| W1a      |       3,000 |        2,998.00 |          37.09 |            2,998.20 |            14.14 |
| W1a      |       5,000 |        5,003.50 |          31.02 |            5,003.53 |            19.68 |
| W1a      |       7,500 |        7,497.53 |          34.37 |            7,497.37 |            29.82 |
| W1a      |      10,000 |        9,988.08 |          39.10 |            9,987.72 |            34.17 |
| W1a      |      15,000 |       14,966.97 |          62.66 |           14,961.43 |            50.56 |
| W1a      |      20,000 |      **713.85** | **203,161.60** |           19,957.68 |           115.84 |
| W1b      |       1,000 |          996.45 |          43.55 |              996.23 |            27.45 |
| W3b      |       1,000 |          996.25 |          25.05 |              996.27 |            19.49 |
| W4       |         500 |          501.65 |          48.29 |              501.72 |            31.09 |
| W4       |       1,000 |          996.63 |          60.32 |              996.47 |            37.66 |
| W4       |       1,200 |        1,195.52 |          68.29 |            1,195.33 |            43.68 |
| W4       |       1,500 |        1,492.80 |          93.89 |            1,493.07 |            59.36 |
| W4       |       2,000 |        **8.33** | **300,154.88** |            1,995.98 |           114.62 |
| W4       |       2,500 |               — |              — |            2,491.42 |           255.23 |
| W4       |       3,000 |               — |              — |        **2,451.72** |    **24,363.01** |

- **W1a at 20,000/s.** The load generators dropped 1,154,634 of 1,197,464
  requests to Aux. Restate completed all 1,197,464.
- **W4 at 2,000/s.** Of 119,790 requests to Aux, 911 succeeded, 105,508 failed
  and 13,371 were dropped. Restate completed all 119,790.
- **W4 at 3,000/s.** Restate eventually completed all 179,883 requests.
  Its p99 reached 24.36 seconds.

## Workload and conditions

Each of three AWS availability zones in US East (N. Virginia) had one
`c8gd.4xlarge` server with local NVMe, one `c8g.4xlarge` application host
and one `c8g.2xlarge` load generator. Each server allowed 16 vCPUs and 27 GiB
of memory for the engine and its storage processes.

- **Aux** ran one process per server with four FoundationDB client threads.
  FoundationDB 7.4.8 used two replicas, six storage processes and one
  transaction log process per server, with one commit proxy for the cluster.
- **Restate 1.8.2-rc.1** used 48 partitions and replicated partitions and logs
  across two zones. Log servers ran with RocksDB write-ahead log `fsync` disabled.
- **Preload.** Both systems ran 450,744 application steps before each workload
  group. Aux measurements began after all 18 storage processes held data and
  four consecutive checks showed no queued or active data transfers.
