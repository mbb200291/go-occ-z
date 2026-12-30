package core

import (
	"errors"
	"iter"
	"maps"
	"os"
	"testing"
)

type recoveryWriteSet struct{ Set }

func (recoveryWriteSet) All() iter.Seq2[string, bool] {
	return func(yield func(string, bool) bool) {
		if yield("created", true) && yield("updated", true) && yield("deleted", false) {
			yield("failed", true)
		}
	}
}

type recoveryTxn struct{ Transaction }

func (recoveryTxn) GetID() string      { return "interrupted" }
func (recoveryTxn) GetWriteSet() Set   { return recoveryWriteSet{} }
func (recoveryTxn) GetData(string) any { return "new" }

type recoveryAdapter struct {
	data     map[string]string
	writeErr error
}

func (a recoveryAdapter) Read(target string) (any, bool, error) {
	value, exists := a.data[target]
	if !exists {
		return nil, false, nil
	}
	return value, true, nil
}

func (a recoveryAdapter) Write(target string, value any) error {
	a.data[target] = value.(string)
	if target == "failed" {
		return a.writeErr
	}
	return nil
}

func (a recoveryAdapter) Delete(target string) error {
	delete(a.data, target)
	return nil
}

func (recoveryAdapter) Serialize(value any) ([]byte, error) {
	return []byte(value.(string)), nil
}

func (recoveryAdapter) UnSerialize(data []byte) (any, error) {
	return string(data), nil
}

func TestRecoveryAfterPartialCommit(t *testing.T) {
	t.Chdir(t.TempDir())
	txn := recoveryTxn{}
	original := map[string]string{"updated": "old", "deleted": "restore", "failed": "intact", "unrelated": "keep"}
	writeErr := errors.New("write failed after mutating target")
	data := maps.Clone(original)

	if _, err := Commit(txn, recoveryAdapter{data: data, writeErr: writeErr}, nil); !errors.Is(err, writeErr) || !errors.Is(err, errNeedsRollback) {
		t.Fatalf("Commit error = %v, want %v", err, writeErr)
	}
	partial := map[string]string{"created": "new", "updated": "new", "failed": "new", "unrelated": "keep"}
	if !maps.Equal(data, partial) {
		t.Fatalf("storage before recovery = %v, want %v", data, partial)
	}
	backup := ".occ/interrupted.jsonl"
	if _, err := os.Stat(backup); err != nil {
		t.Fatalf("backup missing after failed commit: %v", err)
	}

	// Run startup recovery without the injected write failure.
	if err := Recovery(recoveryAdapter{data: data}); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(data, original) {
		t.Fatalf("storage after recovery = %v, want %v", data, original)
	}
	if _, err := os.Stat(backup); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected recovery to remove backup, stat error = %v", err)
	}
}

func TestRecoveryRejectsIncompleteRecordBeforeRestoring(t *testing.T) {
	for name, record := range map[string]string{
		"missing existence": `{"Target":"x","Content":null}`,
		"missing target":    `{"Exist":false,"Content":null}`,
		"missing content":   `{"Target":"x","Exist":true}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			h := NewBackupFileHandler("invalid")
			if err := h.SaveBackup(BackupEntry{Target: "created", Exist: false}); err != nil {
				t.Fatal(err)
			}
			file, err := os.OpenFile(h.path(), os.O_WRONLY|os.O_APPEND, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = file.WriteString(record + "\n")
			if err := errors.Join(err, file.Close()); err != nil {
				t.Fatal(err)
			}

			original := map[string]string{"created": "new", "x": "keep"}
			data := maps.Clone(original)
			if err := Recovery(recoveryAdapter{data: data}); err == nil {
				t.Error("Recovery accepted an incomplete record")
			}
			if !maps.Equal(data, original) {
				t.Errorf("Recovery changed storage: got %v, want %v", data, original)
			}
			if _, err := os.Stat(h.path()); err != nil {
				t.Errorf("Recovery did not preserve the backup: %v", err)
			}
		})
	}
}

type batchProbe struct {
	recoveryAdapter
	failRead  error
	mutations []string
}

func (a *batchProbe) Read(key string) (any, bool, error) {
	if key == "failed" && a.failRead != nil {
		return nil, false, a.failRead
	}
	return a.recoveryAdapter.Read(key)
}

func (a *batchProbe) Write(key string, value any) error {
	a.mutations = append(a.mutations, key)
	return a.recoveryAdapter.Write(key, value)
}

func (a *batchProbe) Delete(key string) error {
	a.mutations = append(a.mutations, key)
	return a.recoveryAdapter.Delete(key)
}

func TestBackupFailurePrecedesMutations(t *testing.T) {
	t.Chdir(t.TempDir())
	injected := errors.New("cannot back up last target")
	a := &batchProbe{recoveryAdapter: recoveryAdapter{data: map[string]string{"updated": "old", "deleted": "old"}}, failRead: injected}
	if _, err := commitWithRollback(recoveryTxn{}, a, nil); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	if len(a.mutations) != 0 {
		t.Fatalf("mutations during backup failure: %v", a.mutations)
	}
	if _, err := os.Stat(NewBackupFileHandler("interrupted").path()); !os.IsNotExist(err) {
		t.Fatalf("partial backup remains: %v", err)
	}
}
