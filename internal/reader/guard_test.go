package reader

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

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
	"100:0:0:1::1", "::10.0.0.1", "::ffff:0:10.0.0.1", "2001:2::1", "2001:10::1", "3fff::1", "5f00::1",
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

// A Reader given no Fetch client still refuses an advertised URL that leads
// inside, by name or by address, and follows no redirect.
func TestDefaultFetchGuarded(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	r := &Reader{}
	for _, u := range []string{srv.URL + "/", "http://localhost:" + port + "/"} {
		if _, err := r.get(t.Context(), u, 16); !errors.Is(err, resolve.ErrNotPublic) {
			t.Errorf("%s: %v, want %v", u, err, resolve.ErrNotPublic)
		}
	}
	if tr := defaultFetch.Transport.(*http.Transport); tr.Proxy != nil {
		t.Error("the default fetch client takes a proxy")
	}
	for _, c := range []*http.Client{defaultFetch, defaultHost} {
		if err := c.CheckRedirect(nil, nil); !errors.Is(err, http.ErrUseLastResponse) {
			t.Errorf("a default client follows redirects: %v", err)
		}
	}
}
