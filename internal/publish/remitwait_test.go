package publish

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/acceptance"
	bpub "github.com/lightwebinc/bcommon/publish"
)

// A payee that answers 503 with a Retry-After is not sent its remittance
// again on the next pass, is sent it again once that time has come, and is
// owed all the while: nothing is dropped.
func TestARemittanceNotTakenWaitsBeforeItIsSentAgain(t *testing.T) {
	r := newRaceRig(t)
	r.p.cfg.Accept = acceptance.DefaultPolicy()
	r.p.cfg.Status = &bpub.Arcade{Base: r.cs.URL + "/arcade"}
	var hits atomic.Int32
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Retry-After", "120")
		http.Error(w, `{"code":"ERR_BUSY"}`, http.StatusServiceUnavailable)
	}))
	defer busy.Close()
	race := r.put("k", Bounty{Satoshis: 10_000, T: 1, K: 1, Retention: 3600, DeadlineBlocks: 500, CheckC: 30})
	a := r.provider("a")
	passed(race, a, r.advertise(a, 2_000_000_000, nil), 1)
	now := time.Now()
	r.p.cfg.Now = func() time.Time { return now }

	_, err := r.p.Settle(r.ctx, race, false)
	if !errors.Is(err, ErrNotYet) {
		t.Fatalf("settle: %v", err)
	}
	// The payee's front is the busy one from here on.
	py := &race.Settlement.Payees[0]
	py.Front, py.After, py.Wait, py.Last = busy.URL, 0, 0, ""
	if err := r.p.saveRace(race); err != nil {
		t.Fatal(err)
	}
	owed := func(when string) {
		t.Helper()
		_, err := r.p.Settle(r.ctx, race, false)
		py = &race.Settlement.Payees[0]
		if !errors.Is(err, ErrNotYet) || py.Done() || race.Remitted() {
			t.Fatalf("%s: the payee is no longer owed: %v %+v", when, err, py)
		}
	}
	owed("first send")
	sent := hits.Load()
	if sent == 0 || py.Wait != 120 || py.After != now.Add(120*time.Second).Unix() || py.Last == "" {
		t.Fatalf("a 503 with Retry-After 120: %d request(s), %+v", sent, py)
	}
	now = now.Add(10 * time.Second)
	owed("the next pass")
	if hits.Load() != sent {
		t.Fatalf("sent again %d s into a wait of 120", 10)
	}
	now = now.Add(111 * time.Second)
	owed("after the wait")
	if hits.Load() == sent {
		t.Fatal("not sent again after the wait")
	}
	if py.Wait != 240 {
		t.Fatalf("the wait doubles: %d", py.Wait)
	}
}

// The wait doubles from remitWaitFirst to remitWaitMost; a Retry-After
// asks for longer, up to the same bound; an answer that is taken clears it.
func TestRemittanceWaitGrowsToItsBound(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	py := &PayeeRecord{Rank: 1}
	var got []int64
	for range 9 {
		py.later(now, "")
		got = append(got, py.Wait)
	}
	want := []int64{10, 20, 40, 80, 160, 320, 600, 600, 600}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("waits %v, want %v", got, want)
		}
	}
	if py.After != now.Add(remitWaitMost).Unix() {
		t.Fatalf("after %d", py.After)
	}
	for _, c := range []struct {
		retry string
		want  int64
	}{{"10", 10}, {"45", 45}, {"86400", 600}, {"soon", 10}, {"-3", 10}, {"0", 10}} {
		py := &PayeeRecord{Rank: 1}
		py.later(now, c.retry)
		if py.Wait != c.want {
			t.Errorf("Retry-After %q: wait %d, want %d", c.retry, py.Wait, c.want)
		}
	}
	py.answered(http.StatusOK, nil)
	if py.After != 0 || py.Wait != 0 || !py.Remitted {
		t.Fatalf("taken: %+v", py)
	}
}
