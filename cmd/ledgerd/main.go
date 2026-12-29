// Command ledgerd serves the ledger over HTTP.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/bhaveet007/ledgerd/internal/httpapi"
	"github.com/bhaveet007/ledgerd/internal/journal"
	"github.com/bhaveet007/ledgerd/internal/ledger"
	"github.com/bhaveet007/ledgerd/internal/relay"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	dir := flag.String("data", "data", "data directory")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(*addr, *dir, log); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(addr, dir string, log *slog.Logger) (err error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	l, err := ledger.Open(func(apply func([]byte) error) (ledger.Journal, error) {
		return journal.Open(filepath.Join(dir, "journal.wal"), apply)
	}, time.Now)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, l.Close()) }()

	r := &relay.Relay{Source: l, Publisher: relay.LogPublisher{Log: log}, Cursor: relay.FileCursor(filepath.Join(dir, "relay.cursor")), Log: log, MinBackoff: 50 * time.Millisecond, MaxBackoff: 30 * time.Second}
	srv := &http.Server{Addr: addr, Handler: httpapi.New(l, log), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: time.Minute}

	failed, relayDone := make(chan error, 2), make(chan struct{})
	go func() {
		defer close(relayDone)
		if err := r.Run(ctx); !errors.Is(err, context.Canceled) {
			failed <- err
		}
	}()
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()
	log.Info("listening", "addr", addr)

	select {
	case <-ctx.Done():
	case err = <-failed:
	}
	stop()
	<-relayDone
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(err, srv.Shutdown(shutdown))
}
