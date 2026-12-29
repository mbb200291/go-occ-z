package redisocc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	imp "github.com/mbb200291/go-occ-z/internal"
	"github.com/mbb200291/go-occ-z/occ"
)

// This test store is shared by sequential workers with separate journals.
type archiveDir string

func (d archiveDir) Write(info occ.TransactionInfo, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(string(d), info.ID), b, 0600)
}
func (d archiveDir) Read(id string) (io.ReadCloser, error) {
	return os.Open(filepath.Join(string(d), id))
}
func (d archiveDir) Delete(id string) error { return os.Remove(filepath.Join(string(d), id)) }

func testSharedHistory(t *testing.T, ctx context.Context, socket, addr string) {
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "x")
	if err := os.WriteFile(path, []byte("before"), 0600); err != nil {
		t.Fatal(err)
	}
	var id string
	for _, want := range []string{"after", "before"} {
		w := launchWorker(t, ctx, socket, path, "history", "OCC_TEST_CLUSTER_ADDR="+addr, "OCC_TEST_HISTORY="+dir, "OCC_TEST_RESTORE="+id)
		out, err := io.ReadAll(w.stdout)
		if err != nil {
			t.Fatal(err)
		}
		if err = w.cmd.Wait(); err != nil {
			t.Fatalf("%v: %s%s", err, out, w.stderr)
		}
		var next string
		if _, err = fmt.Sscanf(string(out), "id=%s", &next); err != nil || next == id {
			t.Fatalf("invalid result %s", out)
		}
		id = next
		if b, err := os.ReadFile(path); err != nil || string(b) != want {
			t.Fatal(string(b), err)
		}
	}
}

func runHistoryWorker(t *testing.T, m occ.Manager) {
	h := m.(occ.HistoryManager)
	var r occ.Result
	var err error
	if id := os.Getenv("OCC_TEST_RESTORE"); id != "" {
		r, err = h.RestoreBefore(id)
	} else {
		r, err = h.RunWithResult([]occ.Command{command(func(c occ.Context) (any, error) { return nil, c.SetData("x", "after") })})
	}
	if err != nil || r.HistoryErr != nil || !r.HistoryRecorded {
		t.Fatal(r, err)
	}
	fmt.Printf("id=%s\n", r.TxnID)
}

func TestHistoryLostFinish(t *testing.T) {
	t.Chdir(t.TempDir())
	store := newContainer("history", mockRedis(func(op, id string) (string, error) {
		if op == "finish" {
			return "", errors.New("lost reply")
		}
		return "1", nil
	}))
	dir := archiveDir(t.TempDir())
	a := counterFile{path: filepath.Join(t.TempDir(), "x")}
	m, err := imp.NewManager(a, &coordinator{store: store}, occ.Config{History: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Lock.Close()
	r, err := m.RunWithResult([]occ.Command{command(func(c occ.Context) (any, error) { return nil, c.SetData("x", "after") })})
	if !errors.Is(err, ErrFinish) || !r.HistoryRecorded || r.HistoryErr != nil {
		t.Fatal(r, err)
	}
	if _, err = os.Stat(filepath.Join(string(dir), r.TxnID)); err != nil {
		t.Fatal(err)
	}
	if _, err = m.RestoreBefore(r.TxnID); !errors.Is(err, occ.ErrRecoveryRequired) {
		t.Fatal(err)
	}
}
