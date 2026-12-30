package core

import (
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"time"
)

// RetryProcess retries only validation conflicts. Each attempt must create a
// fresh transaction and context before calling Process.
func RetryProcess(options RetryOptions, process func() error) error {
	delay := options.BaseDelay
	for attempt := 0; ; attempt++ {
		err := process()
		// Wrapped command/storage errors must not trigger a replay.
		if err != ErrConflict || attempt >= options.MaxRetries {
			return err
		}
		time.Sleep(retryWait(delay, options.Jitter))
		delay += min(delay, options.MaxDelay-delay)
	}
}

type RetryOptions struct {
	MaxRetries int // Additional attempts after the initial attempt.
	BaseDelay  time.Duration
	MaxDelay   time.Duration
	Jitter     bool // Randomize waits between 50% and 100% of the current delay.
}

// Keep exponential growth independent of the randomized wait.
func retryWait(delay time.Duration, jitter bool) time.Duration {
	if !jitter {
		return delay
	}
	return delay - time.Duration(rand.Int64N(int64(delay/2)+1))
}

// Coordinator orders attempts and tracks their visibility during validation.
type Coordinator interface {
	Begin(txn Transaction, exclusive bool) error // Assign ReadTime and register before Execute.
	Validate(Transaction) error                  // Assign ValidateTime, publish, and remove conflicts.
	Finish(Transaction) error                    // Publish WriteTime after commit or completed rollback.
	Leave(txn Transaction, validated bool) error // Clean up without discarding a validated writer.
}

func Process(txn Transaction, ctx Context, adpt TargetAdapter, history HistoryStore, cmds []Command, coord Coordinator, exclusive bool) (outcomes []any, recorded bool, err error) {
	txn.SetWriteTime(math.MaxInt64)
	if err := coord.Begin(txn, exclusive); err != nil {
		return nil, recorded, err
	}
	validated := false
	defer func() {
		if leaveErr := coord.Leave(txn, validated); leaveErr != nil {
			outcomes = nil
			err = errors.Join(err, leaveErr)
		}
	}()

	outcomes, err = Execute(ctx, cmds)
	if err != nil {
		return nil, recorded, fmt.Errorf("%w : %w", ErrExecute, err)
	}
	if err := coord.Validate(txn); err != nil {
		return nil, recorded, err
	}
	validated = true

	if txn.GetWriteSet().Size() > 0 {
		recorded, err = commitWithRollback(txn, adpt, history)
	}
	// The dirty interval includes rollback. A storage panic skips Finish.
	if finishErr := coord.Finish(txn); finishErr != nil {
		return nil, recorded, errors.Join(err, finishErr)
	}
	if err != nil {
		return nil, recorded, err
	}
	return outcomes, recorded, nil
}

type Set interface {
	IsDisjoint(Set) bool
	Contains(string) bool
	All() iter.Seq2[string, bool]
	Size() int
}

type TimeStamp comparable

type Transaction interface {
	GetID() string

	GetReadTime() uint64     // readtime will init as inf
	GetValidateTime() uint64 // validatetime will init as inf
	GetWriteTime() uint64    // writetime will init as inf

	SetReadTime(uint64)
	SetValidateTime(uint64)
	SetWriteTime(uint64)

	GetWriteSet() Set
	GetReadSet() Set

	GetData(string) any
}

type TransactionContainer interface {
	Add(Transaction)
	Remove(Transaction)
	GetMin() (Transaction, bool)

	IterTill(uint64, func(uint64, Transaction) bool)
}

var (
	ErrRead     = errors.New("occ: read failed")
	ErrExecute  = errors.New("occ: execution failed")
	ErrCommit   = errors.New("occ: commit failed")
	ErrConflict = errors.New("occ: validation conflict")
	ErrRollback = errors.New("occ: rollback failed")
)
