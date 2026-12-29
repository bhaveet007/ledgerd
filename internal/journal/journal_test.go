package journal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func collect(t *testing.T, path string) ([][]byte, *Journal, error) {
	t.Helper()
	var got [][]byte
	j, err := Open(path, func(p []byte) error { got = append(got, bytes.Clone(p)); return nil })
	return got, j, err
}

func write(t *testing.T, path string, recs ...[]byte) {
	t.Helper()
	_, j, err := collect(t, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Append(recs...); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
}

// Cutting the file at every possible byte must always recover an exact prefix of what was written.
func TestRecoversPrefixAtEveryCut(t *testing.T) {
	dir := t.TempDir()
	recs := [][]byte{[]byte("alpha"), []byte("be"), {}, []byte("a longer fourth record")}
	full := filepath.Join(dir, "full")
	write(t, full, recs...)
	data, err := os.ReadFile(full)
	if err != nil {
		t.Fatal(err)
	}
	for cut := 0; cut <= len(data); cut++ {
		p := filepath.Join(dir, "cut")
		if err := os.WriteFile(p, data[:cut], 0o600); err != nil {
			t.Fatal(err)
		}
		got, j, err := collect(t, p)
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		for i := range got {
			if !bytes.Equal(got[i], recs[i]) {
				t.Fatalf("cut %d: record %d = %q", cut, i, got[i])
			}
		}
		// The log must stay usable after dropping the tail.
		if err := j.Append([]byte("next")); err != nil {
			t.Fatal(err)
		}
		j.Close()
		again, j2, err := collect(t, p)
		if err != nil || len(again) != len(got)+1 {
			t.Fatalf("cut %d: reopened with %d records, want %d, err %v", cut, len(again), len(got)+1, err)
		}
		j2.Close()
	}
}

func TestRefusesCorruptionInTheMiddle(t *testing.T) {
	p := filepath.Join(t.TempDir(), "wal")
	write(t, p, []byte("first"), []byte("second"))
	data, _ := os.ReadFile(p)
	data[headerSize] ^= 0xff
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := collect(t, p); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestFailsClosedAfterWriteError(t *testing.T) {
	_, j, err := collect(t, filepath.Join(t.TempDir(), "wal"))
	if err != nil {
		t.Fatal(err)
	}
	j.f.Close() // simulate the disk going away
	if err := j.Append([]byte("x")); err == nil {
		t.Fatal("expected an error")
	}
	if err := j.Append([]byte("x")); !errors.Is(err, ErrFailed) {
		t.Fatalf("got %v, want ErrFailed", err)
	}
}
