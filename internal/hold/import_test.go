package hold

import "testing"

func TestImportRejectsIncompleteOutage(t *testing.T) {
	q := Queue{"org", "repo", "main"}
	if validRecord(q, "state", []byte(`{"outage":{"id":"pause","signal":"runner"}}`)) {
		t.Fatal("accepted an outage with no attempt map")
	}
	if !validRecord(q, "state", []byte(`{"outage":{"id":"pause","signal":"runner","attempts":{"stage":true}}}`)) {
		t.Fatal("rejected a recorded attempt")
	}
}
