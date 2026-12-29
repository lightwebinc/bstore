package publish

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

// testFetch is the tests' client for the tested URL: a challenge has no
// default one.
var testFetch = &http.Client{Timeout: 30 * time.Second}

// A challenge given no fetch client is refused with an error, before any
// request is drawn or posted.
func TestChallengeRefusesNilClient(t *testing.T) {
	p := &Publisher{}
	res, err := p.Challenge(context.Background(), &Challenge{Size: 1, Front: "http://127.0.0.1:1"}, nil)
	if !errors.Is(err, ErrNoFetch) || res != nil {
		t.Fatalf("nil client: got %v, %v; want ErrNoFetch", res, err)
	}
}
