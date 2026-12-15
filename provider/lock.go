package provider

import (
	"context"
	"errors"
	"fmt"

	"github.com/lightwebinc/bcommon/homelock"
)

// ErrInUse is a data directory another process has open: two processes
// writing one provider's wallet and state would each overwrite the other's
// record of what it spent.
var ErrInUse = errors.New("provider: the data directory is in use by another process")

// LockData takes the data directory for this process: a flock that
// excludes every other process on this host, and the lease that names the
// host using the directory and refuses another host on a shared or
// synchronized file tree (bcommon homelock). hostID, when empty, is the
// configuration's host_id. A directory leased to another host is a
// homelock.ErrLeased, naming -take-lease. Release it with the returned
// function; it may be called more than once.
func LockData(ctx context.Context, cfg *Config, takeLease bool, hostID string) (func(), error) {
	if hostID == "" {
		hostID = cfg.HostID
	}
	unlock, err := homelock.Lock(ctx, cfg.Data, homelock.Options{TakeLease: takeLease, Override: "-take-lease", HostID: hostID})
	if errors.Is(err, homelock.ErrInUse) {
		return nil, fmt.Errorf("%w: %s (one bstore-provider run, fund or rescan at a time)", ErrInUse, cfg.Data)
	}
	return unlock, err
}
