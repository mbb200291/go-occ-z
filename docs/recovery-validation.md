# Recovery validation

The file adapter integration test runs a real transaction in a subprocess
against files in a temporary directory. One case exits after creating,
replacing, and deleting files, while the undo backup still exists. The
other lets commit remove the backup before exit. A fresh manager verifies
that startup rolls back the interrupted commit and preserves the completed one.

```sh
go test -race -count=3 -run '^TestFileAdapterRecoveryAcrossProcesses$' ./occ
```

The regular Go test workflow runs the test on Linux, macOS, and Windows.
The test checks process restart on the runner's filesystem with the test
adapter. Windows skips directory sync, so its coverage is process restart.

Power-loss behavior remains unverified. A separate storage test needs a
disposable VM or machine with its own test volume. Cut power while the
backup is synced and storage is partly changed, then repeat after commit
has reported success. In each case, restart with the same volume and
verify every target against the expected pre- or post-commit state. Record
the OS, filesystem, mount options, adapter, and storage configuration.
