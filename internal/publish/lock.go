package publish

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/lightwebinc/bcommon/homelock"
)

// ErrInUse is an identity directory another process has open: two
// processes writing one identity's state would each overwrite the other's
// record of what it spent.
var ErrInUse = errors.New("publish: the identity is in use by another process")

// TakeLeaseFlag is the option that moves an identity's lease to this host,
// named in a lease refusal.
const TakeLeaseFlag = "-take-lease"

// dirLock is the identity directory's homelock: an exclusive flock, held
// while a Publisher is open and released when the process ends, and the
// lease that names the host using the directory, which refuses another
// host on a shared or synchronized file tree.
type dirLock struct{ unlock func() }

func (l *dirLock) release() {
	if l != nil && l.unlock != nil {
		l.unlock()
		l.unlock = nil
	}
}

// lockDirWait takes the directory, waiting up to wait for another process
// to release it: a gateway restarted while a command has its identity open
// starts once the command ends. takeLease and hostID are homelock's
// Options.TakeLease and Options.HostID. A directory leased to another host
// is a homelock.ErrLeased.
func lockDirWait(ctx context.Context, dir string, wait time.Duration, takeLease bool, hostID string) (*dirLock, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	unlock, err := homelock.Lock(ctx, dir, homelock.Options{Wait: wait, TakeLease: takeLease, Override: TakeLeaseFlag, HostID: hostID})
	if errors.Is(err, homelock.ErrInUse) {
		return nil, fmt.Errorf("%w: %s", ErrInUse, dir)
	}
	if err != nil {
		return nil, err
	}
	return &dirLock{unlock: unlock}, nil
}

// LockDir takes an identity's directory for a command that changes its
// wallet without opening a Publisher (fund, rescan): the same lock and
// lease Open takes, without waiting. Release it with the returned function.
func LockDir(ctx context.Context, dir string, takeLease bool, hostID string) (func(), error) {
	l, err := lockDirWait(ctx, dir, 0, takeLease, hostID)
	if err != nil {
		return nil, err
	}
	return l.release, nil
}
