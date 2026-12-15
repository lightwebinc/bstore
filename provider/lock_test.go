package provider

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lightwebinc/bcommon/homelock"
)

// TestLockData: a second holder is refused; another host's lease is
// refused naming -take-lease, and moved by it; a lease taken under a host
// id (the configuration's host_id, or the flag over it) is that id's alone.
func TestLockData(t *testing.T) {
	ctx := context.Background()
	cfg := &Config{Data: t.TempDir()}
	unlock, err := LockData(ctx, cfg, false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockData(ctx, cfg, false, ""); !errors.Is(err, ErrInUse) {
		t.Fatalf("second holder: %v", err)
	}
	unlock()

	other := `{"v":1,"host":"other.example","since":"2026-01-01T00:00:00Z"}` + "\n"
	if err := os.WriteFile(filepath.Join(cfg.Data, homelock.LeaseFile), []byte(other), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LockData(ctx, cfg, false, ""); !errors.Is(err, homelock.ErrLeased) || !strings.Contains(err.Error(), "-take-lease") {
		t.Fatalf("another host's lease: %v", err)
	}
	take := func(takeLease bool, hostID string) error {
		u, err := LockData(ctx, cfg, takeLease, hostID)
		if err == nil {
			u()
		}
		return err
	}
	if err := take(true, ""); err != nil {
		t.Fatal(err)
	}
	if err := take(false, ""); err != nil {
		t.Fatal(err)
	}

	cfg.HostID = "instance-a"
	if err := take(true, ""); err != nil {
		t.Fatal(err)
	}
	if err := take(false, ""); err != nil {
		t.Fatalf("the configuration's host_id: %v", err)
	}
	if err := take(false, "instance-b"); !errors.Is(err, homelock.ErrLeased) {
		t.Fatalf("another host id: %v", err)
	}
	cfg.HostID = ""
	if err := take(false, ""); !errors.Is(err, homelock.ErrLeased) {
		t.Fatalf("no host id: %v", err)
	}
	if err := take(false, "instance-a"); err != nil {
		t.Fatalf("the flag's host id: %v", err)
	}
}
