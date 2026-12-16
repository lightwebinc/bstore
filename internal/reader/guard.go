package reader

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"

	"github.com/lightwebinc/bcommon/resolve"
)

// PublicOnly is a net.Dialer's Control for every connection to an advertised
// URL. It runs once for each address a connection is tried to, after name
// resolution and before the connect, so it judges the address the socket
// will reach and not the name: a name that passes a check and then resolves
// to an inside address is still refused. The rule is resolve.IsPublic.
func PublicOnly(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("%w: %q", resolve.ErrNotPublic, address)
	}
	if a := ap.Addr().Unmap(); !resolve.IsPublic(a) {
		return fmt.Errorf("%w: %s", resolve.ErrNotPublic, ap.Addr())
	}
	return nil
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// defaultFetch reaches advertisers' URLs for a Reader given no Fetch client:
// public addresses only, no proxy from the environment, no redirects.
var defaultFetch = &http.Client{Timeout: 2 * time.Minute, CheckRedirect: noRedirect, Transport: &http.Transport{
	DialContext:         (&net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second, Control: PublicOnly}).DialContext,
	MaxIdleConnsPerHost: 4, IdleConnTimeout: 90 * time.Second, ResponseHeaderTimeout: time.Minute}}

// HostIdleConns is how many idle connections to each overlay host a
// client that asks hosts keeps. Reads ask hosts from many goroutines at
// once; a connection past the idle limit is closed when its answer is read,
// and the next ask dials again. A small limit under load turned most asks
// into a new TCP connection and left the closed ones in TIME_WAIT.
const HostIdleConns = 64

// defaultHost asks hosts for a Reader given no HTTP client. Hosts are the
// operator's own choice and may be inside, so there is no address guard;
// there is no proxy from the environment and no redirects.
var defaultHost = &http.Client{Timeout: 2 * time.Minute, CheckRedirect: noRedirect,
	Transport: &http.Transport{MaxIdleConnsPerHost: HostIdleConns, IdleConnTimeout: 90 * time.Second}}
