package main

import (
	"reflect"
	"testing"

	"github.com/rbtr/shunt/internal/engine"
)

func TestQueueLabelsFromEnv(t *testing.T) {
	for _, tc := range []struct {
		name, queued, testing, merged string
		want                          engine.QueueLabels
	}{
		{"disabled", "", " ,\t, ", ",,", engine.QueueLabels{}},
		{"queued only", "waiting", "", "", engine.QueueLabels{Queued: []string{"waiting"}}},
		{"testing only", "", "in progress", "", engine.QueueLabels{Testing: []string{"in progress"}}},
		{"merged only", "", "", "done, release", engine.QueueLabels{Merged: []string{"done", "release"}}},
		{"shared labels", " queue/wait, shared,queue/wait ", "shared, ,CI,shared", " done,shared,done,", engine.QueueLabels{
			Queued:  []string{"queue/wait", "shared"},
			Testing: []string{"shared", "CI"},
			Merged:  []string{"done", "shared"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SHUNT_QUEUED_LABELS", tc.queued)
			t.Setenv("SHUNT_TESTING_LABELS", tc.testing)
			t.Setenv("SHUNT_MERGED_LABELS", tc.merged)
			if got := queueLabelsFromEnv(); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("labels = %#v, want %#v", got, tc.want)
			}
		})
	}
}
