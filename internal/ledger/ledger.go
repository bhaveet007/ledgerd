package ledger

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sync"
	"time"
)

// Journal is the durability port. Append must be all-or-error and durable on return.
type Journal interface {
	Append(payloads ...[]byte) error
	Close() error
}

// OpenJournal opens a journal and replays its existing records.
type OpenJournal func(apply func([]byte) error) (Journal, error)

const (
	maxBatch   = 512
	queueDepth = 4096
)

var (
	validID       = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
	validCurrency = regexp.MustCompile(`^[A-Z]{3}$`)
)

type command struct {
	account  *Account
	transfer *Transfer
	reply    chan result
}

type result struct {
	account  Account
	transfer Transfer
	err      error
}

// Ledger serialises writes through one goroutine and commits them in groups, so concurrent callers share an fsync.
type Ledger struct {
	journal Journal
	now     func() time.Time
	queue   chan command
	done    chan struct{}

	closeMu sync.RWMutex // guards closed and sends on queue
	closed  bool

	mu      sync.RWMutex // guards state, changed and failed
	state   *state
	changed chan struct{} // closed and replaced on every commit
	failed  bool
}

// Open replays the journal and starts the writer.
func Open(open OpenJournal, now func() time.Time) (*Ledger, error) {
	s := newState()
	j, err := open(func(p []byte) error {
		var r record
		if err := json.Unmarshal(p, &r); err != nil {
			return err
		}
		return s.apply(r)
	})
	if err != nil {
		return nil, err
	}
	l := &Ledger{journal: j, now: now, queue: make(chan command, queueDepth), done: make(chan struct{}), state: s, changed: make(chan struct{})}
	go l.run()
	return l, nil
}

// OpenAccount creates an account. Repeating an identical call returns the existing account.
func (l *Ledger) OpenAccount(ctx context.Context, id, currency string, overdraft bool) (Account, error) {
	if !validID.MatchString(id) || !validCurrency.MatchString(currency) {
		return Account{}, fmt.Errorf("%w: account id or currency", ErrInvalid)
	}
	r := l.submit(ctx, command{account: &Account{ID: id, Currency: currency, Overdraft: overdraft}})
	return r.account, r.err
}

// Transfer moves money exactly once per key. If ctx ends first the outcome is unknown: retry with the same key.
func (l *Ledger) Transfer(ctx context.Context, req Request) (Transfer, error) {
	switch {
	case !validID.MatchString(req.Key):
		return Transfer{}, fmt.Errorf("%w: idempotency key", ErrInvalid)
	case req.Amount <= 0:
		return Transfer{}, fmt.Errorf("%w: amount must be positive", ErrInvalid)
	case req.From == req.To:
		return Transfer{}, fmt.Errorf("%w: accounts must differ", ErrInvalid)
	}
	r := l.submit(ctx, command{transfer: &Transfer{Request: req, At: l.now().UTC()}})
	return r.transfer, r.err
}

func (l *Ledger) submit(ctx context.Context, c command) result {
	c.reply = make(chan result, 1)
	l.closeMu.RLock()
	if l.closed {
		l.closeMu.RUnlock()
		return result{err: ErrClosed}
	}
	select {
	case l.queue <- c:
		l.closeMu.RUnlock()
	case <-ctx.Done():
		l.closeMu.RUnlock()
		return result{err: ctx.Err()}
	}
	select {
	case r := <-c.reply:
		return r
	case <-ctx.Done():
		return result{err: ctx.Err()}
	}
}

func (l *Ledger) run() {
	defer close(l.done)
	for first := range l.queue {
		cmds := []command{first}
	drain:
		for len(cmds) < maxBatch {
			select {
			case c, ok := <-l.queue:
				if !ok {
					break drain
				}
				cmds = append(cmds, c)
			default:
				break drain
			}
		}
		l.commit(cmds)
	}
}

// commit runs only on the writer goroutine, the sole mutator of state, so it may read state without the lock.
func (l *Ledger) commit(cmds []command) {
	b, results := newBatch(l.state), make([]result, len(cmds))
	for i, c := range cmds {
		if c.account != nil {
			results[i].account, results[i].err = b.open(*c.account)
		} else {
			results[i].transfer, results[i].err = b.transfer(*c.transfer)
		}
	}
	if err := l.persist(b.records); err != nil {
		// Validation errors may have depended on commands that were not saved, so every caller gets the storage error.
		for i := range results {
			results[i] = result{err: fmt.Errorf("%w: %w", ErrUnavailable, err)}
		}
	}
	for i, c := range cmds {
		c.reply <- results[i]
	}
}

func (l *Ledger) persist(records []record) error {
	if len(records) == 0 {
		return nil
	}
	payloads := make([][]byte, len(records))
	for i, r := range records {
		p, err := json.Marshal(r)
		if err != nil {
			return err
		}
		payloads[i] = p
	}
	err := l.journal.Append(payloads...)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.failed = true
		return err
	}
	for _, r := range records {
		if err := l.state.apply(r); err != nil {
			panic("ledger: committed record does not apply: " + err.Error()) // a bug, never bad input
		}
	}
	close(l.changed)
	l.changed = make(chan struct{})
	return nil
}

// Account returns the committed account.
func (l *Ledger) Account(id string) (Account, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	a, ok := l.state.accounts[id]
	if !ok {
		return Account{}, ErrAccountNotFound
	}
	return a, nil
}

// History returns up to limit transfers touching an account with Seq greater than after, oldest first.
func (l *Ledger) History(id string, after uint64, limit int) ([]Transfer, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if _, ok := l.state.accounts[id]; !ok {
		return nil, ErrAccountNotFound
	}
	out := []Transfer{}
	for _, seq := range l.state.byAccount[id] {
		if seq > after && len(out) < limit {
			out = append(out, l.state.transfers[seq-1])
		}
	}
	return out, nil
}

// Since returns committed transfers after seq, and a channel that closes on the next commit.
func (l *Ledger) Since(seq uint64, limit int) ([]Transfer, <-chan struct{}) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	n := uint64(len(l.state.transfers))
	if seq >= n {
		return nil, l.changed
	}
	end := min(n, seq+uint64(limit))
	return append([]Transfer(nil), l.state.transfers[seq:end]...), l.changed
}

// Healthy reports whether the ledger can still accept writes.
func (l *Ledger) Healthy() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return !l.failed
}

// Close stops new work, finishes queued work and closes the journal.
func (l *Ledger) Close() error {
	l.closeMu.Lock()
	if l.closed {
		l.closeMu.Unlock()
		return nil
	}
	l.closed = true
	close(l.queue)
	l.closeMu.Unlock()
	<-l.done
	return l.journal.Close()
}
