"""Add timing probes to the disposable single-batch fixture without changing the shipped code."""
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


# Go overlay only. Do not change the source in the checkout.
trees = os.environ["TREES"]
delay = int(os.environ["DELAY"])
assert trees in ("true", "false") and delay in (0, 1)
instrument("internal/engine/batch_integration_test.go", [
    ("44, 4, 25*time.Minute", "49, 49, 48*time.Minute"),
    ("VerifyMergeTrees: true", "VerifyMergeTrees: " + trees),
    ("if count > width {\n\t\topen, err", "if count == 49 {\n\t\topen, err"),
    ("len(open) != 28", "len(open) != 101"),
    ("fc.ListOpenPRs(ctx, owner, repo", 'fc.ListOpenPRs(forge.WithHeadCheck(ctx, 0, ""), owner, repo'),
    ("t.Logf(\"batch %d: staged", 'fmt.Println("clock staged", time.Now().UnixMicro())\n t.Logf("batch %d: staged'),
], ["TestNativeBatchIntegration", "verifyBatch"])

wait = "if err := c.limiter.wait(ctx, background); err != nil {"
send = "data, status, header, err := c.send(ctx, method, c.apiBase+path, payload, true)"
instrument("internal/forge/resilience.go", [
    ("resp, err := c.http.Do(req)", '''beforeHeaders := time.Now()
        resp, err := c.http.Do(req)
        if strings.Contains(endpoint, "/pulls?state=open") {
            fmt.Println("headers", beforeHeaders.UnixMicro(), time.Since(beforeHeaders).Microseconds())
        }'''),
    (wait, "queued := time.Now()\nerr = c.limiter.wait(ctx, background)\n"
           "waited := time.Since(queued)\nif err != nil {"),
    (send, r'''
        kind := "other"
        for _, key := range []string{"/actions/", "/timeline", "/statuses", "/comments", "/pulls?", "/reviews", "/pulls/", "/branch_protections", "/branches/", "/git/commits/"} {
            if strings.Contains(path, key) {
                kind = key
                break
            }
        }
        var delay time.Duration
        if kind == "/pulls?" {
            _, page, _ := strings.Cut(path, "&page=")
            kind += page
            if page == "2" { delay = 3 * time.Second }
            if page == "3" { delay = 4 * time.Second }
        }
        delay *= DELAY_FACTOR
        if delay > 0 { time.Sleep(delay) }
        sent := time.Now()
        '''.replace("DELAY_FACTOR", str(delay)) + send + r'''
        fmt.Printf("http %d %d %d %d %s %s %d\n", queued.UnixMicro(), waited.Microseconds(), delay.Microseconds(), time.Since(sent).Microseconds(), method, kind, status)'''),
])
instrument("internal/forge/client.go", [
    ("read := len(seen) + len(batch)", '''fmt.Println("page", time.Now().UnixMicro(), limit, len(batch), len(seen), total)
        read := len(seen) + len(batch)'''),
])
instrument("internal/gitops/git.go", [
    ("return gitCommand(ctx, dir, auth, args...).Output()", '''start := time.Now()
        defer func() { fmt.Println("gitcost", start.UnixMicro(), args[0], time.Since(start).Microseconds()) }()
        return gitCommand(ctx, dir, auth, args...).Output()'''),
], ["NativeCommit", "commitLog"])
gate = "status, err := e.runStatus(gateCtx, a)"
instrument("internal/engine/engine.go", [
    ("for len(a.prs) > 0 {", 'for len(a.prs) > 0 {\nfmt.Println("clock preflight",time.Now().UnixMicro(),a.prs[0].Number)'),
    ('e.batchLogger(a).Info("PR released', 'fmt.Println("clock released",time.Now().UnixMicro(),staged.Number)\ne.batchLogger(a).Info("PR released'),
    ('logger.Info("PR merged", "event", "landed"', 'fmt.Println("clock landed",time.Now().UnixMicro(),staged.Number)\nlogger.Info("PR merged", "event", "landed"'),
    (gate, gate + '\nif status == "success" { fmt.Println("clock green", time.Now().UnixMicro()) }'),
], ["readTrees", "land", "confirmMerge", "recordLanded", "notifyPR", "uniqueHead", "withdrawShared", "stagingTrees"])
(tmp / "profile.json").write_text(json.dumps({"Replace": overlay}))
