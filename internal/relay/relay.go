// Package relay delivers committed transfers to a publisher, in order and at least once.
//
// The journal doubles as the outbox: a transfer is durable before it can be published, so there is no dual write.
package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/bhaveet007/ledgerd/internal/ledger"
)

// Source provides committed transfers. The channel closes on the next commit.
type Source interface {
	Since(seq uint64, limit int) ([]ledger.Transfer, <-chan struct{})
}

// Publisher delivers one event. Consumers must deduplicate on Transfer.Seq.
type Publisher interface {
	Publish(ctx context.Context, t ledger.Transfer) error
}

// Cursor remembers the last delivered sequence number.
type Cursor interface {
	Load() (uint64, error)
	Save(seq uint64) error
}

// Relay pumps transfers from a Source to a Publisher.
type Relay struct {
	Source     Source
	Publisher  Publisher
	Cursor     Cursor
	Log        *slog.Logger
	MinBackoff time.Duration
	MaxBackoff time.Duration
}

const pageSize = 256

// Run blocks until ctx ends. A failing publisher is retried forever with jittered exponential backoff,
// because skipping an event would break ordering.
func (r *Relay) Run(ctx context.Context) error {
	seq, err := r.Cursor.Load()
	if err != nil {
		return fmt.Errorf("relay: load cursor: %w", err)
	}
	for {
		page, changed := r.Source.Since(seq, pageSize)
		if len(page) == 0 {
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		for _, t := range page {
			if err := r.deliver(ctx, t); err != nil {
				return err
			}
			seq = t.Seq
			if err := r.Cursor.Save(seq); err != nil {
				return fmt.Errorf("relay: save cursor: %w", err)
			}
		}
	}
}

func (r *Relay) deliver(ctx context.Context, t ledger.Transfer) error {
	wait := r.MinBackoff
	for {
		err := r.Publisher.Publish(ctx, t)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.Log.Warn("publish failed, will retry", "seq", t.Seq, "wait", wait, "err", err)
		select {
		case <-time.After(wait/2 + rand.N(wait/2+1)):
		case <-ctx.Done():
			return ctx.Err()
		}
		wait = min(wait*2, r.MaxBackoff)
	}
}

// FileCursor stores the position in a file, replaced atomically.
type FileCursor string

// Load returns 0 when the file does not exist yet.
func (c FileCursor) Load() (uint64, error) {
	b, err := os.ReadFile(string(c))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
}

// Save is not fsynced: losing the latest position only causes redelivery, which the contract allows.
func (c FileCursor) Save(seq uint64) error {
	tmp := string(c) + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatUint(seq, 10)), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, string(c))
}

// LogPublisher writes events as JSON log lines. It stands in for a broker client.
type LogPublisher struct{ Log *slog.Logger }

// Publish logs the event.
func (p LogPublisher) Publish(_ context.Context, t ledger.Transfer) error {
	b, err := json.Marshal(t)
	if err != nil {
		return err
	}
	p.Log.Info("transfer committed", "event", json.RawMessage(b))
	return nil
}
