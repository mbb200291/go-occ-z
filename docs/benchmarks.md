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

The direct baseline uses the same adapter writes as `Commit`. The JSONL run
also reads and serializes the original data, appends and syncs the backup,
then removes it and syncs its directory. The comparison excludes command
execution, OCC validation, retries, and initialization.

Median milliseconds per commit across five runs of 100 operations each.
File-backed targets sync their data in both modes.

| Storage | Targets | Direct | With JSONL | Added |
| --- | ---: | ---: | ---: | ---: |
| Memory | 1 | <0.001 | 9.28 | 9.28 |
| Memory | 8 | <0.001 | 33.81 | 33.80 |
| File | 1 | 3.60 | 12.97 | 9.37 |
| File | 8 | 30.85 | 71.63 | 40.78 |

The added column uses the unrounded medians. These are local measurements
from one macOS machine with Go 1.25. Disk and filesystem behavior can change
the results.

```sh
go test ./occ/internal/core -run '^$' -bench '^BenchmarkCommitBackup$' -benchtime=100x -count=5
```

[Raw commit timings](benchmark-results/jsonl-commit.txt)
