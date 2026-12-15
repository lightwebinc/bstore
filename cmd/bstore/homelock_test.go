package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lightwebinc/bcommon/homelock"
	"github.com/lightwebinc/bstore/internal/publish"
)

// TestIdentityLease: an identity another process holds is refused; one
// leased to another host is refused naming -take-lease; -take-lease moves
// the lease here; a lease taken under -host-id is that identity's alone.
// s3d fund with no payment takes the identity, opens its wallet, and only
// then says what it needs: that answer is the lock let through.
func TestIdentityLease(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	cfgPath := filepath.Join(dir, "s3d.json")
	cfg := map[string]any{
		"data": data, "node": "http://127.0.0.1:1", "settle": "rpc:http://127.0.0.1:1/rpc", "headers": "http://127.0.0.1:1",
		"hosts": []string{"http://127.0.0.1:1"}, "providers": []string{"https://127.0.0.1:1"},
		"identities":  []string{"main"},
		"access_keys": []map[string]any{{"id": "LEASETESTKEY", "secret": "lease-test-secret-0123456789abcdef", "identity": "main"}},
		"buckets": []map[string]any{{"bucket": "example_photos_hmqzvtkwrx",
			"owner": "02c6047f9441ed7d6d3045406e95c07cd85c778e4b8cef3ca7abac09b95c709ee5", "id": strings.Repeat("ab", 32)}},
	}
	raw, _ := json.Marshal(cfg)
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(dir, "home")
	cli := func(args ...string) (string, int) {
		t.Helper()
		_, errb, code := runCLI(t, home, args...)
		return errb, code
	}
	fund := func(pre ...string) (string, int) {
		t.Helper()
		return cli(append(pre, "s3d", "fund", "-config", cfgPath, "-identity", "main")...)
	}
	want := func(errb string, code int, has string) {
		t.Helper()
		if code != exitUsage || !strings.Contains(errb, has) {
			t.Fatalf("exit %d, want %d with %q:\n%s", code, exitUsage, has, errb)
		}
	}
	const through = "fund needs -beef FILE"
	if errb, code := cli("s3d", "init", "-config", cfgPath); code != 0 {
		t.Fatalf("s3d init: exit %d\n%s", code, errb)
	}
	ident := filepath.Join(data, "identities", "main")

	errb, code := fund()
	want(errb, code, through)

	unlock, err := publish.LockDir(context.Background(), ident, false, "")
	if err != nil {
		t.Fatal(err)
	}
	errb, code = fund()
	want(errb, code, "one process at a time")
	unlock()

	other := `{"v":1,"host":"other.example","since":"2026-01-01T00:00:00Z"}` + "\n"
	if err := os.WriteFile(filepath.Join(ident, homelock.LeaseFile), []byte(other), 0o600); err != nil {
		t.Fatal(err)
	}
	errb, code = fund()
	want(errb, code, `leased to the host "other.example"`)
	want(errb, code, "-take-lease")
	errb, code = fund("-take-lease")
	want(errb, code, through)
	if l, err := homelock.ReadLease(ident); err != nil || l.Host == "other.example" {
		t.Fatalf("lease after -take-lease: %+v %v", l, err)
	}
	errb, code = fund()
	want(errb, code, through)

	errb, code = fund("-take-lease", "-host-id", "instance-a")
	want(errb, code, through)
	errb, code = fund("-host-id", "instance-a")
	want(errb, code, through)
	errb, code = fund()
	want(errb, code, "-take-lease")
	errb, code = fund("-host-id", "instance-b")
	want(errb, code, "-take-lease")
}
