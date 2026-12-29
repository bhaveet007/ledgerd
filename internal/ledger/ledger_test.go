package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bhaveet007/ledgerd/internal/journal"
	"github.com/bhaveet007/ledgerd/internal/ledger"
)

func file(path string) ledger.OpenJournal {
	return func(apply func([]byte) error) (ledger.Journal, error) { return journal.Open(path, apply) }
}

func open(t testing.TB, path string) *ledger.Ledger {
	t.Helper()
	l, err := ledger.Open(file(path), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func seed(t testing.TB, l *ledger.Ledger, n int, funds int64) {
	t.Helper()
	ctx := context.Background()
	if _, err := l.OpenAccount(ctx, "world", "INR", true); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		id := fmt.Sprintf("acc-%d", i)
		if _, err := l.OpenAccount(ctx, id, "INR", false); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Transfer(ctx, ledger.Request{Key: "fund-" + id, From: "world", To: id, Amount: funds}); err != nil {
			t.Fatal(err)
		}
	}
}

func balance(t testing.TB, l *ledger.Ledger, id string) int64 {
	t.Helper()
	a, err := l.Account(id)
	if err != nil {
		t.Fatal(err)
	}
	return a.Balance
}

// Concurrent random transfers must conserve money, never overdraw, and survive a restart unchanged.
func TestInvariantsUnderConcurrencyAndRestart(t *testing.T) {
	const accounts, workers, perWorker = 8, 32, 60
	path := filepath.Join(t.TempDir(), "wal")
	l := open(t, path)
	seed(t, l, accounts, 1000)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), 1))
			for i := range perWorker {
				from := r.IntN(accounts)
				req := ledger.Request{Key: fmt.Sprintf("w%d-%d", w, i), From: fmt.Sprintf("acc-%d", from), To: fmt.Sprintf("acc-%d", (from+1+r.IntN(accounts-1))%accounts), Amount: 1 + r.Int64N(700)}
				if _, err := l.Transfer(context.Background(), req); err != nil && !errors.Is(err, ledger.ErrInsufficientFunds) {
					t.Errorf("transfer: %v", err)
				}
			}
		})
	}
	wg.Wait()
	before, total := map[string]int64{}, balance(t, l, "world")
	for i := range accounts {
		id := fmt.Sprintf("acc-%d", i)
		before[id] = balance(t, l, id)
		if before[id] < 0 {
			t.Errorf("%s is overdrawn: %d", id, before[id])
		}
		total += before[id]
	}
	if total != 0 {
		t.Errorf("money was created or destroyed: total %d", total)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2 := open(t, path)
	for id, want := range before {
		if got := balance(t, l2, id); got != want {
			t.Errorf("after restart %s = %d, want %d", id, got, want)
		}
	}
}

func TestSameKeyMovesMoneyOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	l := open(t, path)
	seed(t, l, 2, 100)
	req := ledger.Request{Key: "pay-1", From: "acc-0", To: "acc-1", Amount: 60}
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if _, err := l.Transfer(context.Background(), req); err != nil {
				t.Errorf("retry: %v", err)
			}
		})
	}
	wg.Wait()
	if got := balance(t, l, "acc-0"); got != 40 {
		t.Fatalf("balance = %d, want 40", got)
	}
	l.Close()
	l = open(t, path) // keys must survive a restart
	if _, err := l.Transfer(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if got := balance(t, l, "acc-0"); got != 40 {
		t.Fatalf("balance after restart = %d, want 40", got)
	}
	req.Amount = 1
	if _, err := l.Transfer(context.Background(), req); !errors.Is(err, ledger.ErrKeyReused) {
		t.Fatalf("got %v, want ErrKeyReused", err)
	}
}

func TestRejections(t *testing.T) {
	l := open(t, filepath.Join(t.TempDir(), "wal"))
	seed(t, l, 2, 100)
	ctx := context.Background()
	if _, err := l.OpenAccount(ctx, "usd", "USD", false); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		req  ledger.Request
		want error
	}{
		"zero amount":  {ledger.Request{Key: "a", From: "acc-0", To: "acc-1"}, ledger.ErrInvalid},
		"same account": {ledger.Request{Key: "b", From: "acc-0", To: "acc-0", Amount: 1}, ledger.ErrInvalid},
		"no key":       {ledger.Request{From: "acc-0", To: "acc-1", Amount: 1}, ledger.ErrInvalid},
		"unknown":      {ledger.Request{Key: "c", From: "acc-0", To: "nope", Amount: 1}, ledger.ErrAccountNotFound},
		"currency":     {ledger.Request{Key: "d", From: "acc-0", To: "usd", Amount: 1}, ledger.ErrCurrencyMismatch},
		"too much":     {ledger.Request{Key: "e", From: "acc-0", To: "acc-1", Amount: 101}, ledger.ErrInsufficientFunds},
		"overflow":     {ledger.Request{Key: "f", From: "world", To: "acc-1", Amount: 1<<63 - 1}, ledger.ErrOverflow},
	} {
		if _, err := l.Transfer(ctx, c.req); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", name, err, c.want)
		}
	}
	if _, err := l.OpenAccount(ctx, "usd", "INR", false); !errors.Is(err, ledger.ErrAccountExists) {
		t.Errorf("got %v, want ErrAccountExists", err)
	}
}

type brokenJournal struct{ err error }

func (b *brokenJournal) Append(...[]byte) error { return b.err }
func (b *brokenJournal) Close() error           { return nil }

func TestStorageFailureIsNeverAcknowledged(t *testing.T) {
	b := &brokenJournal{}
	l, err := ledger.Open(func(func([]byte) error) (ledger.Journal, error) { return b, nil }, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	seed(t, l, 2, 100)
	b.err = errors.New("disk full")
	if _, err := l.Transfer(context.Background(), ledger.Request{Key: "x", From: "acc-0", To: "acc-1", Amount: 10}); !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("got %v, want ErrUnavailable", err)
	}
	if got := balance(t, l, "acc-0"); got != 100 {
		t.Errorf("an unsaved transfer changed the balance to %d", got)
	}
	if l.Healthy() {
		t.Error("ledger should report unhealthy")
	}
}

func BenchmarkTransfer(b *testing.B) {
	for _, callers := range []int{1, 64, 512} {
		b.Run(fmt.Sprintf("callers=%d", callers), func(b *testing.B) {
			l := open(b, filepath.Join(b.TempDir(), "wal"))
			seed(b, l, 2, 1)
			next := make(chan int, callers)
			var wg sync.WaitGroup
			b.ResetTimer()
			for range callers {
				wg.Go(func() {
					for i := range next {
						if _, err := l.Transfer(context.Background(), ledger.Request{Key: fmt.Sprintf("b%d", i), From: "world", To: "acc-0", Amount: 1}); err != nil {
							b.Error(err)
						}
					}
				})
			}
			for i := range b.N {
				next <- i
			}
			close(next)
			wg.Wait()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "transfers/s")
		})
	}
}
