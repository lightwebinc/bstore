package s3d

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/resolve"
)

// notPublicAddrs are refused: the shared address space, NAT64, "this
// network", the reserved block, loopback, link-local, RFC 1918, unique local
// and the forms that carry an inside IPv4 address.
var notPublicAddrs = []string{
	"100.64.0.1", "100.127.255.254", "64:ff9b::a00:1", "64:ff9b::7f00:1", "0.0.0.0", "0.1.2.3", "240.0.0.1", "255.255.255.255",
	"127.0.0.1", "127.8.8.8", "::1", "169.254.169.254", "fe80::1", "fe80::1%lo",
	"10.1.2.3", "172.16.0.1", "172.31.255.254", "192.168.0.1", "fc00::1", "fd12:3456::1",
	"::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254", "::ffff:100.64.0.1", "::ffff:0.0.0.1", "::ffff:240.0.0.1",
	"::", "224.0.0.1", "ff02::1", "198.18.0.1", "192.0.2.1", "2001:db8::1", "2002:a00:1::1", "2001::1", "100::1", "fec0::1",
}

// The transport refuses every address that is not public at the dial, and
// with private addresses allowed the guard is off.
func TestFetchTransportRefusesNotPublic(t *testing.T) {
	tr := fetchTransport(nil, false)
	for _, a := range notPublicAddrs {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		c, err := tr.DialContext(ctx, "tcp", net.JoinHostPort(a, "9"))
		cancel()
		if err == nil {
			_ = c.Close()
			t.Errorf("%s: connected", a)
			continue
		}
		// A host without IPv6 fails before the guard is asked.
		if !errors.Is(err, resolve.ErrNotPublic) && !errors.Is(err, syscall.EAFNOSUPPORT) {
			t.Errorf("%s: %v, want %v", a, err, resolve.ErrNotPublic)
		}
	}
}

// The check is made at the dial, on the address a name resolved to: a URL
// whose host is a name, which no check of the URL could refuse, is refused
// when the name leads inside. This is what stops DNS rebinding.
func TestFetchTransportChecksAtDial(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	u := "http://localhost:" + port + "/"

	hc := &http.Client{Transport: fetchTransport(nil, false), Timeout: 10 * time.Second}
	if resp, err := hc.Get(u); err == nil {
		_ = resp.Body.Close()
		t.Fatal("a name that resolves to loopback was fetched")
	} else if !errors.Is(err, resolve.ErrNotPublic) {
		t.Fatalf("%v, want %v", err, resolve.ErrNotPublic)
	}

	hc = &http.Client{Transport: fetchTransport(nil, true), Timeout: 10 * time.Second}
	resp, err := hc.Get(u)
	if err != nil {
		t.Fatalf("fetch_private: %v", err)
	}
	_ = resp.Body.Close()
}

// The rule itself, on the addresses the dialer hands it.
func TestPublicOnly(t *testing.T) {
	for _, a := range notPublicAddrs {
		if err := PublicOnly("tcp", net.JoinHostPort(a, "443"), nil); !errors.Is(err, resolve.ErrNotPublic) {
			t.Errorf("%s: %v, want %v", a, err, resolve.ErrNotPublic)
		}
	}
	for _, a := range []string{"8.8.8.8", "2606:4700:4700::1111", "::ffff:93.184.216.34"} {
		if err := PublicOnly("tcp", net.JoinHostPort(a, "443"), nil); err != nil {
			t.Errorf("%s: %v", a, err)
		}
	}
	for _, a := range []string{"", "localhost:443", "8.8.8.8"} {
		if err := PublicOnly("tcp", a, nil); !errors.Is(err, resolve.ErrNotPublic) {
			t.Errorf("%q: %v, want %v", a, err, resolve.ErrNotPublic)
		}
	}
}
