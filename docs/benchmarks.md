# JSONL benchmarks

## Sequential and parallel OCC

Both modes use the JSONL backup implementation at `f4354a4`. The baseline
uses one worker and the parallel run uses ten. The workload has ten requests
on an 8 × 8 matrix and a simulated 10 ms wait per attempt. Each cell in the
table is median serial time divided by median parallel time across three
paired runs on an Apple M4.

| Storage | Targets per request | 10:0 read/write | 5:5 | 0:10 |
| --- | ---: | ---: | ---: | ---: |
| File | 1 | 10.32× | 3.20× | 2.92× |
| File | 2 | 10.55× | 2.49× | 2.32× |
| File | 4 | 10.66× | 2.22× | 1.36× |
| Memory | 1 | 10.46× | 5.83× | 3.43× |
| Memory | 2 | 9.90× | 2.87× | 3.13× |
| Memory | 4 | 10.50× | 2.58× | 1.63× |

Memory-backed writes still use JSONL backups on disk. This small run shows
how this workload behaves. Read-only results are sensitive to timing noise
because the simulated waits dominate.

Run from the [matrix-demo module](https://github.com/mbb200291/go-occ-z-usecase/tree/main/matrix-demo):

```sh
go run ./cmd/matrix-bench -n 8 -requests 10 -workers 10 \
  -coverage 0.015625,0.03125,0.0625 -read-parts 10,5,0 \
  -repeats 3 -warmups 0 -work-delay 10ms -plot=false -out /tmp/occ-jsonl-bench
```

## JSONL backup latency

Each transaction updates 1, 4, or 8 existing three-byte values. Direct writes
call the adapter. The JSONL case calls `Commit`, which backs up all targets
and syncs the backup before the first write. Both cases use the same adapter.
The file adapter syncs each target write. The memory adapter keeps targets in
RAM, and its JSONL backup goes to disk.

Times are in milliseconds per transaction on an Apple M4 running macOS and
Go 1.25.0. Each value is the median of five runs of 100 transactions. Added
latency is the difference between the unrounded medians. The benchmark excludes
command execution, validation, retries, and manager initialization.

| Storage | Targets | Direct | With JSONL | Added latency |
| --- | ---: | ---: | ---: | ---: |
| Memory | 1 | <0.001 | 9.14 | 9.14 |
| Memory | 4 | <0.001 | 9.34 | 9.33 |
| Memory | 8 | <0.001 | 9.70 | 9.70 |
| File | 1 | 4.35 | 12.95 | 8.60 |
| File | 4 | 16.73 | 24.62 | 7.89 |
| File | 8 | 30.21 | 39.63 | 9.42 |

```sh
go test ./occ/internal/core -run '^$' -bench '^BenchmarkCommitBackup$' -benchtime=100x -count=5
```

[Raw commit timings](benchmark-results/jsonl-commit.txt)
