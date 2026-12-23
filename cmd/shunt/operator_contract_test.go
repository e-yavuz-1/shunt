package main

import (
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/hold"
)

func TestContractControlCredentials(t *testing.T) {
	if action := os.Getenv("SHUNT_TEST_ACTION"); action != "" {
		os.Args = []string{"shunt", action, "{}"}
		main()
		return
	}
	for _, action := range []string{"hold", "unhold", "drain", "resume", "run-now", "cancel", "cancel-hold"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestContractControlCredentials$")
		cmd.Env = []string{"SHUNT_TEST_ACTION=" + action}
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), "SHUNT_OPERATOR_TOKEN") {
			t.Errorf("%s: expected operator credentials error, got %s", action, out)
		}
	}
}

var fullSHA = regexp.MustCompile("^[0-9a-f]{40}([0-9a-f]{24})?$")

// Frozen acceptance rules from the original operator package.
func previousValid(c hold.Command) bool {
	if c.Action == "resolve_cancel" {
		if c.Run <= 0 || c.IfHold == "" || c.Scope != "queue" {
			return false
		}
		c.Action, c.Run, c.IfHold = "unhold", 0, ""
	}
	if c.Action == "drain" || c.Action == "resume" || c.Action == "reset_budget" {
		if c.Scope != "queue" || c.Cancel || !c.Until.IsZero() || (c.Action != "drain") != (c.IfHold != "") {
			return false
		}
		c.Action, c.IfHold = "hold", ""
	}
	if c.Action == "run_now" {
		if c.Scope != "queue" || c.Window == "" || len(c.Window) > 128 || c.Cancel || !c.Until.IsZero() || c.IfHold != "" {
			return false
		}
		c.Action = "hold"
	} else if c.Window != "" {
		return false
	}
	if c.IfHold != "" && c.Action != "unhold" {
		return false
	}
	if c.Action == "cancel" || c.Action == "cancel_hold" {
		if c.Scope != "sha" || c.Run <= 0 || c.Stage == "" || len(c.Stage) > 512 || c.Cancel ||
			(c.Action == "cancel" && (c.OnPush || !c.Until.IsZero())) {
			return false
		}
		c.Action = "hold"
	} else if c.Run != 0 || c.Stage != "" {
		return false
	}
	if c.ID == "" || len(c.ID) > 200 || strings.TrimSpace(c.Reason) == "" || len(c.Reason) > 1024 ||
		(c.Action != "hold" && c.Action != "unhold") || len(c.Batch) > 512 {
		return false
	}
	if c.Action == "unhold" && (c.Cancel || c.OnPush || !c.Until.IsZero()) {
		return false
	}
	switch c.Scope {
	case "queue", "batch":
		return c.PR == 0 && c.SHA == "" && !c.OnPush && (c.Scope == "batch") == (c.Batch != "")
	case "pr":
		return c.PR > 0 && c.Batch == "" && ((!c.OnPush && c.SHA == "") || (c.OnPush && fullSHA.MatchString(c.SHA)))
	case "sha":
		return c.PR > 0 && c.Batch == "" && fullSHA.MatchString(c.SHA)
	}
	return false
}

func TestContractCommandCompatibility(t *testing.T) {
	count := 0
	for _, action := range []string{"hold", "unhold", "run_now", "drain", "resume", "reset_budget", "cancel", "cancel_hold", "resolve_cancel", "unknown"} {
		for _, scope := range []string{"queue", "batch", "pr", "sha", "unknown"} {
			for bits := range 1024 {
				c := hold.Command{ID: "a", Action: action, Scope: scope, Reason: "check", Cancel: bits&1 != 0, OnPush: bits&2 != 0}
				if bits&4 != 0 {
					c.Until = time.Unix(1, 0)
				}
				if bits&8 != 0 {
					c.PR = 1
				}
				if bits&16 != 0 {
					c.Batch = "batch"
				}
				if bits&32 != 0 {
					c.Stage = "stage"
				}
				if bits&64 != 0 {
					c.Run = 1
				}
				if bits&128 != 0 {
					c.IfHold = "actor/id"
				}
				if bits&256 != 0 {
					c.Window = "w"
				}
				for _, sha := range []string{"", "invalid", strings.Repeat("a", 40), strings.Repeat("b", 64)} {
					c.SHA = sha
					if bits&512 != 0 {
						c.Reason = " "
					}
					if c.Valid() != previousValid(c) {
						t.Fatalf("validation changed: %+v", c)
					}
					count++
				}
			}
		}
	}
	t.Logf("compared %d commands", count)
}
