// Package ledger implements a double-entry ledger with durable, idempotent transfers.
package ledger

import (
	"errors"
	"time"
)

// Domain errors. Callers match them with errors.Is.
var (
	ErrInvalid           = errors.New("invalid request")
	ErrAccountNotFound   = errors.New("account not found")
	ErrAccountExists     = errors.New("account already exists with different settings")
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrCurrencyMismatch  = errors.New("currency mismatch")
	ErrKeyReused         = errors.New("idempotency key was used with a different request")
	ErrOverflow          = errors.New("balance would overflow")
	ErrClosed            = errors.New("ledger is closed")
	ErrUnavailable       = errors.New("ledger is unavailable after a storage failure")
)

// Account holds money in one currency. Balances are integers in minor units (paise, cents).
type Account struct {
	ID       string `json:"id"`
	Currency string `json:"currency"`
	// Overdraft allows a negative balance. Use it for accounts that represent the outside world.
	Overdraft bool  `json:"overdraft"`
	Balance   int64 `json:"balance"`
}

// Request asks to move Amount from one account to another.
type Request struct {
	Key    string `json:"key"`
	From   string `json:"from"`
	To     string `json:"to"`
	Amount int64  `json:"amount"`
}

// Transfer is a committed movement. Seq is gap-free and defines the global order.
type Transfer struct {
	Seq      uint64    `json:"seq"`
	Currency string    `json:"currency"`
	At       time.Time `json:"at"`
	Request
}

// record is one journal entry: exactly one field is set.
type record struct {
	Account  *Account  `json:"account,omitempty"`
	Transfer *Transfer `json:"transfer,omitempty"`
}
