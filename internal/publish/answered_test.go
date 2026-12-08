package publish

import "testing"

// What a payee's answer to its remittance does to the writer's record: a
// refusal is final, an outage is not.
func TestPayeeAnswer(t *testing.T) {
	for _, c := range []struct {
		status        int
		done, refused bool
	}{
		{200, true, false},
		{202, true, false},
		{400, true, true},
		{429, false, false},
		{500, false, false},
		{503, false, false},
	} {
		py := &PayeeRecord{Rank: 1}
		py.answered(c.status, []byte(`{"code":"ERR_X"}`))
		if py.Done() != c.done || (py.Refused != "") != c.refused {
			t.Errorf("%d: done %v refused %q", c.status, py.Done(), py.Refused)
		}
		if !c.done && py.Last == "" {
			t.Errorf("%d: nothing kept to show why it is sent again", c.status)
		}
	}
}
