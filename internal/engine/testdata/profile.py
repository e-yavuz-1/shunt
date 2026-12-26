"""Add timing probes to both comparison builds without changing the shipped code."""
import json
import os
from pathlib import Path

tmp = Path(os.environ["RUNNER_TEMP"])
overlay = {}


def instrument(path, probes, spans=()):
    source = Path(path)
    text = source.read_text()
    for name in spans:
        signature, = (line for line in text.splitlines()
                      if line.startswith("func ") and f" {name}(" in line)
        probes.append((signature, signature + f'''
            println("phase {name}", time.Now().UnixMicro())
            defer func() {{ println("phase /{name}", time.Now().UnixMicro()) }}()'''))
    for anchor, replacement in probes:
        if text.count(anchor) != 1:
            raise SystemExit(f"unexpected instrumentation point in {path}")
        text = text.replace(anchor, replacement)
    target = tmp / source.name
    target.write_text(text)
    overlay[str(source.resolve())] = str(target)


# Durations use the monotonic clock. The wall-clock stamp joins the independent
# observer to the engine on this runner. Never log request paths or payloads.
wait = "if err := c.limiter.wait(ctx, background); err != nil {"
send = "data, status, header, err := c.send(ctx, method, c.apiBase+path, payload, true)"
instrument("internal/forge/resilience.go", [
    (wait, "queued := time.Now()\nerr = c.limiter.wait(ctx, background)\n"
           "waited := time.Since(queued)\nif err != nil {"),
    (send, "sent := time.Now()\n" + send + r'''
        elapsed := time.Since(sent)
        kind := "other"
        for _, key := range []string{"/actions/", "/timeline", "/statuses", "/comments", "/pulls?", "/reviews", "/pulls/", "/branch_protections", "/branches/", "/git/commits/"} {
            if strings.Contains(path, key) {
                kind = key
                break
            }
        }
        fmt.Printf("request %d %d %d %t %s %s %d\n", sent.UnixMilli(), waited.Microseconds(),
            elapsed.Microseconds(), kind == "/actions/", method, kind, queued.UnixMicro())'''),
])

gate = "status, err := e.runStatus(gateCtx, a)"
check = "func (e *Engine) invalidateStaleActive(ctx context.Context, a *activeBatch) (bool, error) {"
instrument("internal/engine/history.go", [], ["buildAttempt"])
instrument("internal/engine/batch_integration_test.go", [], ["TestNativeBatchIntegration", "verifyBatch"])
instrument("internal/engine/engine.go", [
    ("for len(a.prs) > 0 {", 'for len(a.prs) > 0 {\nprintln("phase preflight", time.Now().UnixMicro())'),
    ('e.batchLogger(a).Info("PR released', 'println("phase released", time.Now().UnixMicro())\ne.batchLogger(a).Info("PR released'),
    (gate, "poll := time.Now()\n" + gate + r'''
        fmt.Printf("poll %s %d %d %s\n", a.stagingSHA, poll.UnixMilli(), time.Now().UnixMilli(), status)'''),
    (check, check + r'''
        start := time.Now()
        defer func() { fmt.Printf("checks %s %d %d\n", a.stagingSHA, start.UnixMilli(), time.Now().UnixMilli()) }()'''),
], ["readTrees", "land", "confirmMerge", "recordLanded", "cleanupBatch"])
(tmp / "profile.json").write_text(json.dumps({"Replace": overlay}))
