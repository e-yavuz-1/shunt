"""Add timing probes to both comparison builds without changing the shipped code."""
import json
import os
from pathlib import Path

tmp = Path(os.environ["RUNNER_TEMP"])
overlay = {}


def instrument(path, probes):
    source = Path(path)
    text = source.read_text()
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
        fmt.Printf("request %d %d %d %t\n", sent.UnixMilli(), waited.Microseconds(),
            time.Since(sent).Microseconds(), strings.Contains(path, "/actions/"))'''),
])

gate = "status, err := e.runStatus(gateCtx, a)"
check = "func (e *Engine) invalidateStaleActive(ctx context.Context, a *activeBatch) (bool, error) {"
instrument("internal/engine/engine.go", [
    (gate, "poll := time.Now()\n" + gate + r'''
        fmt.Printf("poll %s %d %d %s\n", a.stagingSHA, poll.UnixMilli(), time.Now().UnixMilli(), status)'''),
    (check, check + r'''
        start := time.Now()
        defer func() { fmt.Printf("checks %s %d %d\n", a.stagingSHA, start.UnixMilli(), time.Now().UnixMilli()) }()'''),
])
(tmp / "profile.json").write_text(json.dumps({"Replace": overlay}))
