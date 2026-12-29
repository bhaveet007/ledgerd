// Package httpapi exposes the ledger over HTTP and JSON.
package httpapi

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/bhaveet007/ledgerd/internal/ledger"
)

const (
	maxBody  = 16 << 10
	pageSize = 100
)

// status maps domain errors to responses. Order matters only for readability: errors do not overlap.
var status = []struct {
	err  error
	code int
	name string
}{
	{ledger.ErrInvalid, http.StatusBadRequest, "invalid_request"},
	{ledger.ErrAccountNotFound, http.StatusNotFound, "account_not_found"},
	{ledger.ErrAccountExists, http.StatusConflict, "account_exists"},
	{ledger.ErrKeyReused, http.StatusConflict, "idempotency_key_reused"},
	{ledger.ErrInsufficientFunds, http.StatusUnprocessableEntity, "insufficient_funds"},
	{ledger.ErrCurrencyMismatch, http.StatusUnprocessableEntity, "currency_mismatch"},
	{ledger.ErrOverflow, http.StatusUnprocessableEntity, "balance_overflow"},
	{ledger.ErrClosed, http.StatusServiceUnavailable, "unavailable"},
	{ledger.ErrUnavailable, http.StatusServiceUnavailable, "unavailable"},
}

type api struct {
	ledger *ledger.Ledger
	log    *slog.Logger
}

// New returns the HTTP handler.
func New(l *ledger.Ledger, log *slog.Logger) http.Handler {
	a, mux := &api{l, log}, http.NewServeMux()
	mux.HandleFunc("POST /v1/accounts", a.openAccount)
	mux.HandleFunc("GET /v1/accounts/{id}", a.account)
	mux.HandleFunc("GET /v1/accounts/{id}/transfers", a.history)
	mux.HandleFunc("POST /v1/transfers", a.transfer)
	mux.HandleFunc("GET /healthz", a.health)
	return mux
}

func (a *api) openAccount(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ID        string `json:"id"`
		Currency  string `json:"currency"`
		Overdraft bool   `json:"overdraft"`
	}
	if !a.decode(w, r, &in) {
		return
	}
	acc, err := a.ledger.OpenAccount(r.Context(), in.ID, in.Currency, in.Overdraft)
	a.respond(w, r, http.StatusOK, acc, err)
}

func (a *api) transfer(w http.ResponseWriter, r *http.Request) {
	var in struct {
		From   string `json:"from"`
		To     string `json:"to"`
		Amount int64  `json:"amount"`
	}
	if !a.decode(w, r, &in) {
		return
	}
	t, err := a.ledger.Transfer(r.Context(), ledger.Request{Key: r.Header.Get("Idempotency-Key"), From: in.From, To: in.To, Amount: in.Amount})
	a.respond(w, r, http.StatusOK, t, err)
}

func (a *api) account(w http.ResponseWriter, r *http.Request) {
	acc, err := a.ledger.Account(r.PathValue("id"))
	a.respond(w, r, http.StatusOK, acc, err)
}

func (a *api) history(w http.ResponseWriter, r *http.Request) {
	var after uint64
	if s := r.URL.Query().Get("after"); s != "" {
		var err error
		if after, err = strconv.ParseUint(s, 10, 64); err != nil {
			a.respond(w, r, 0, nil, ledger.ErrInvalid)
			return
		}
	}
	ts, err := a.ledger.History(r.PathValue("id"), after, pageSize)
	a.respond(w, r, http.StatusOK, map[string]any{"transfers": ts}, err)
}

func (a *api) health(w http.ResponseWriter, r *http.Request) {
	if !a.ledger.Healthy() {
		a.respond(w, r, 0, nil, ledger.ErrUnavailable)
		return
	}
	a.respond(w, r, http.StatusOK, map[string]string{"status": "ok"}, nil)
}

func (a *api) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		a.respond(w, r, 0, nil, ledger.ErrInvalid)
		return false
	}
	return true
}

func (a *api) respond(w http.ResponseWriter, r *http.Request, code int, body any, err error) {
	if err != nil {
		if r.Context().Err() != nil {
			return // the client has gone
		}
		code, body = http.StatusInternalServerError, map[string]string{"error": "internal"}
		for _, s := range status {
			if errors.Is(err, s.err) {
				code, body = s.code, map[string]string{"error": s.name}
				break
			}
		}
		if code >= 500 {
			a.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		a.log.Debug("write response", "err", err)
	}
}
