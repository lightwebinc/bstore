package module

import (
	"slices"
	"testing"

	bmodule "github.com/lightwebinc/bcommon/module"
)

// TestRefusalKinds: every reason is final or not yet, never both, and
// every reason named as not yet is one the manager counts.
func TestRefusalKinds(t *testing.T) {
	reasons := Reasons
	for r := range notYet {
		if !slices.Contains(reasons, r) {
			t.Fatalf("%q is not a reason", r)
		}
	}
	for _, r := range reasons {
		var err error = &Refused{App: "bstore", Reason: r, Detail: "d", NotYet: notYet[r]}
		rf, isRefusal := err.(bmodule.Refusal)
		df, isDeferral := err.(bmodule.Deferral)
		if !isRefusal || !isDeferral || rf.Refused() == df.Deferred() || df.Deferred() != notYet[r] {
			t.Fatalf("%q: refused %v, deferred %v", r, rf.Refused(), df.Deferred())
		}
	}
}
