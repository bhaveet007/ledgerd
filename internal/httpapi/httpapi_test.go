package httpapi

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bhaveet007/ledgerd/internal/journal"
	"github.com/bhaveet007/ledgerd/internal/ledger"
)

func TestAPI(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	l, err := ledger.Open(func(f func([]byte) error) (ledger.Journal, error) { return journal.Open(path, f) }, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	h := New(l, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for _, s := range []struct {
		method, path, key, body string
		code                    int
		contains                string
	}{
		{"POST", "/v1/accounts", "", `{"id":"world","currency":"INR","overdraft":true}`, 200, `"world"`},
		{"POST", "/v1/accounts", "", `{"id":"asha","currency":"INR"}`, 200, `"balance":0`},
		{"POST", "/v1/transfers", "k1", `{"from":"world","to":"asha","amount":500}`, 200, `"seq":1`},
		{"POST", "/v1/transfers", "k1", `{"from":"world","to":"asha","amount":500}`, 200, `"seq":1`},
		{"POST", "/v1/transfers", "k1", `{"from":"world","to":"asha","amount":501}`, 409, "idempotency_key_reused"},
		{"POST", "/v1/transfers", "", `{"from":"world","to":"asha","amount":500}`, 400, "invalid_request"},
		{"POST", "/v1/transfers", "k2", `{"from":"asha","to":"world","amount":501}`, 422, "insufficient_funds"},
		{"POST", "/v1/transfers", "k3", `{"from":"asha","to":"world","amount":1.5}`, 400, "invalid_request"},
		{"GET", "/v1/accounts/asha", "", "", 200, `"balance":500`},
		{"GET", "/v1/accounts/nobody", "", "", 404, "account_not_found"},
		{"GET", "/v1/accounts/asha/transfers", "", "", 200, `"key":"k1"`},
		{"GET", "/v1/accounts/asha/transfers?after=1", "", "", 200, `"transfers":[]`},
		{"GET", "/v1/accounts/asha/transfers?after=x", "", "", 400, "invalid_request"},
		{"GET", "/healthz", "", "", 200, "ok"},
	} {
		r := httptest.NewRequest(s.method, s.path, strings.NewReader(s.body))
		r.Header.Set("Idempotency-Key", s.key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != s.code || !strings.Contains(w.Body.String(), s.contains) {
			t.Errorf("%s %s %s: got %d %s, want %d with %s", s.method, s.path, s.body, w.Code, w.Body, s.code, s.contains)
		}
	}
	l.Close()
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/accounts", strings.NewReader(`{"id":"late","currency":"INR"}`))
	if h.ServeHTTP(w, r); w.Code != http.StatusServiceUnavailable {
		t.Errorf("after close: got %d, want 503", w.Code)
	}
}
