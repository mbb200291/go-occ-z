package core

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

type benchmarkFileAdapter struct{ dir string }

func (a benchmarkFileAdapter) Read(key string) (any, bool, error) {
	data, err := os.ReadFile(filepath.Join(a.dir, key))
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	return string(data), err == nil, err
}

func (a benchmarkFileAdapter) Write(key string, value any) error {
	file, err := os.OpenFile(filepath.Join(a.dir, key), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err := file.WriteString(value.(string)); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func (a benchmarkFileAdapter) Delete(key string) error {
	err := os.Remove(filepath.Join(a.dir, key))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (benchmarkFileAdapter) Serialize(value any) ([]byte, error) {
	return []byte(value.(string)), nil
}

func (benchmarkFileAdapter) UnSerialize(data []byte) (any, error) {
	return string(data), nil
}

// BenchmarkCommitBackup compares the same storage mutations with and without
// Commit's JSONL undo backup. It excludes execution, OCC validation and retries.
func BenchmarkCommitBackup(b *testing.B) {
	for _, backend := range []string{"memory", "file"} {
		for _, size := range []int{1, 4, 8} {
			for _, useBackup := range []bool{false, true} {
				mode := "direct"
				if useBackup {
					mode = "jsonl"
				}
				b.Run(fmt.Sprintf("%s/targets=%d/%s", backend, size, mode), func(b *testing.B) {
					b.Chdir(b.TempDir())
					var adapter TargetAdapter = &testAdapter{values: make(map[string]string)}
					if backend == "file" {
						adapter = benchmarkFileAdapter{dir: b.TempDir()}
					}
					txn := &testTxn{id: "bench", writes: make(testSet), data: make(map[string]any)}
					for i := range size {
						key := fmt.Sprintf("target-%d", i)
						if err := adapter.Write(key, "old"); err != nil {
							b.Fatal(err)
						}
						txn.writes[key] = true
						txn.data[key] = "new"
					}
					if err := os.MkdirAll(".occ", 0700); err != nil {
						b.Fatal(err)
					}
					for b.Loop() {
						if useBackup {
							if _, err := Commit(txn, adapter, nil); err != nil {
								b.Fatal(err)
							}
						} else {
							for key := range txn.GetWriteSet().All() {
								if err := adapter.Write(key, txn.GetData(key)); err != nil {
									b.Fatal(err)
								}
							}
						}
					}
					for key := range txn.GetWriteSet().All() {
						value, exists, err := adapter.Read(key)
						if err != nil || !exists || value != "new" {
							b.Fatalf("%s: got %v, %v, %v", key, value, exists, err)
						}
					}
				})
			}
		}
	}
}
