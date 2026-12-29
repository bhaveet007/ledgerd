package relay

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bhaveet007/ledgerd/internal/ledger"
)

type source struct {
	mu      sync.Mutex
	items   []ledger.Transfer
	changed chan struct{}
}

func (s *source) add(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for range n {
		s.items = append(s.items, ledger.Transfer{Seq: uint64(len(s.items) + 1)})
	}
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *source) Since(seq uint64, limit int) ([]ledger.Transfer, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	end := min(len(s.items), int(seq)+limit)
	return append([]ledger.Transfer(nil), s.items[min(int(seq), end):end]...), s.changed
}

// flaky fails every third call and cancels the run after stop deliveries.
type flaky struct {
	calls, stop int
	got         []uint64
	cancel      context.CancelFunc
}

func (f *flaky) Publish(_ context.Context, t ledger.Transfer) error {
	if f.calls++; f.calls%3 == 0 {
		return errors.New("broker down")
	}
	f.got = append(f.got, t.Seq)
	if len(f.got) == f.stop {
		f.cancel()
	}
	return nil
}

func TestDeliversInOrderThroughFailuresAndRestart(t *testing.T) {
	src, cur := &source{changed: make(chan struct{})}, FileCursor(filepath.Join(t.TempDir(), "cursor"))
	run := func(stop int) []uint64 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		f := &flaky{stop: stop, cancel: cancel}
		r := &Relay{Source: src, Publisher: f, Cursor: cur, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), MinBackoff: time.Microsecond, MaxBackoff: time.Millisecond}
		if err := r.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("run: %v", err)
		}
		return f.got
	}
	src.add(5)
	got := run(5)
	go func() { time.Sleep(5 * time.Millisecond); src.add(4) }() // must wake a waiting relay
	got = append(got, run(4)...)

	// Redelivery is allowed, gaps and reordering are not.
	var last uint64
	for _, seq := range got {
		if seq > last+1 || seq+1 < last {
			t.Fatalf("bad order: %v", got)
		}
		last = max(last, seq)
	}
	if last < 8 {
		t.Fatalf("delivery stopped early: %v", got)
	}
}
