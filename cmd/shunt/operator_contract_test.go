package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestUnknownCommandDoesNotStartDaemon(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestContractControlCredentials$")
	cmd.Env = []string{"SHUNT_TEST_ACTION=dry_run"}
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "unknown command") {
		t.Fatalf("expected a command error, got %s", out)
	}
}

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
