package ledger

import (
	"fmt"
	"math"
)

// state is the in-memory projection of the journal.
type state struct {
	accounts  map[string]Account
	keys      map[string]uint64 // idempotency key -> seq
	transfers []Transfer        // transfers[i].Seq == i+1
	byAccount map[string][]uint64
}

func newState() *state {
	return &state{accounts: map[string]Account{}, keys: map[string]uint64{}, byAccount: map[string][]uint64{}}
}

func (s *state) apply(r record) error {
	switch {
	case r.Account != nil:
		s.accounts[r.Account.ID] = *r.Account
	case r.Transfer != nil:
		t := *r.Transfer
		if t.Seq != uint64(len(s.transfers))+1 {
			return fmt.Errorf("transfer sequence %d follows %d", t.Seq, len(s.transfers))
		}
		from, to := s.accounts[t.From], s.accounts[t.To]
		from.Balance -= t.Amount
		to.Balance += t.Amount
		s.accounts[t.From], s.accounts[t.To] = from, to
		s.keys[t.Key] = t.Seq
		s.transfers = append(s.transfers, t)
		s.byAccount[t.From] = append(s.byAccount[t.From], t.Seq)
		s.byAccount[t.To] = append(s.byAccount[t.To], t.Seq)
	default:
		return fmt.Errorf("empty record")
	}
	return nil
}

// batch validates commands against committed state plus the uncommitted effects of earlier commands
// in the same batch. Nothing reaches state until the batch is durable.
type batch struct {
	base     *state
	accounts map[string]Account
	keys     map[string]Transfer
	records  []record
	seq      uint64
}

func newBatch(s *state) *batch {
	return &batch{base: s, accounts: map[string]Account{}, keys: map[string]Transfer{}, seq: uint64(len(s.transfers))}
}

func (b *batch) account(id string) (Account, bool) {
	if a, ok := b.accounts[id]; ok {
		return a, true
	}
	a, ok := b.base.accounts[id]
	return a, ok
}

func (b *batch) open(a Account) (Account, error) {
	if old, ok := b.account(a.ID); ok {
		if old.Currency != a.Currency || old.Overdraft != a.Overdraft {
			return Account{}, ErrAccountExists
		}
		return old, nil
	}
	b.accounts[a.ID] = a
	b.records = append(b.records, record{Account: &a})
	return a, nil
}

func (b *batch) seen(key string) (Transfer, bool) {
	if t, ok := b.keys[key]; ok {
		return t, true
	}
	if seq, ok := b.base.keys[key]; ok {
		return b.base.transfers[seq-1], true
	}
	return Transfer{}, false
}

func (b *batch) transfer(t Transfer) (Transfer, error) {
	if old, ok := b.seen(t.Key); ok {
		if old.Request != t.Request {
			return Transfer{}, ErrKeyReused
		}
		return old, nil
	}
	from, ok := b.account(t.From)
	if !ok {
		return Transfer{}, fmt.Errorf("%w: %s", ErrAccountNotFound, t.From)
	}
	to, ok := b.account(t.To)
	if !ok {
		return Transfer{}, fmt.Errorf("%w: %s", ErrAccountNotFound, t.To)
	}
	if from.Currency != to.Currency {
		return Transfer{}, ErrCurrencyMismatch
	}
	if to.Balance > math.MaxInt64-t.Amount || from.Balance < math.MinInt64+t.Amount {
		return Transfer{}, ErrOverflow
	}
	if !from.Overdraft && from.Balance < t.Amount {
		return Transfer{}, ErrInsufficientFunds
	}
	from.Balance -= t.Amount
	to.Balance += t.Amount
	b.seq++
	t.Seq, t.Currency = b.seq, from.Currency
	b.accounts[from.ID], b.accounts[to.ID], b.keys[t.Key] = from, to, t
	b.records = append(b.records, record{Transfer: &t})
	return t, nil
}
