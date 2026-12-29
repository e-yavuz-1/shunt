// Command shunt is a Forgejo merge-queue bot (rollup batching + bisection),
// driven by the auto-merge button. It manages either a single repo (SHUNT_REPO)
// or every repo carrying a topic (SHUNT_TOPIC).
package main

import (
	"context"
	"crypto/hmac"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	checkpointbolt "github.com/rbtr/shunt/internal/checkpoint/bolt"
	checkpointpostgres "github.com/rbtr/shunt/internal/checkpoint/postgres"
	"github.com/rbtr/shunt/internal/engine"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/logging"
	"github.com/rbtr/shunt/internal/manager"
	"github.com/rbtr/shunt/internal/metrics"
	"github.com/rbtr/shunt/internal/repoconfig"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func queueLabelsFromEnv() engine.QueueLabels {
	labels := func(key string) []string {
		var names []string
		seen := make(map[string]bool)
		for name := range strings.SplitSeq(os.Getenv(key), ",") {
			name = strings.TrimSpace(name)
			if name != "" && !seen[name] {
				seen[name] = true
				names = append(names, name)
			}
		}
		return names
	}
	return engine.QueueLabels{
		Queued:  labels("SHUNT_QUEUED_LABELS"),
		Testing: labels("SHUNT_TESTING_LABELS"),
		Merged:  labels("SHUNT_MERGED_LABELS"),
	}
}

func envBool(k string, def bool) (bool, error) {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def, nil
	}
	switch strings.ToLower(v) {
	case "1", "t", "true", "y", "yes", "on":
		return true, nil
	case "0", "f", "false", "n", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("bad %s: must be true or false", k)
	}
}

func forgeConfigFromEnv() (forge.Config, error) {
	cfg := forge.DefaultConfig()
	var err error

	cfg.ScheduleActors, err = forge.ParseScheduleActors(os.Getenv("SHUNT_SCHEDULE_ACTORS"))
	if err != nil {
		return cfg, err
	}
	cfg.RequireScheduleHead, err = envBool("SHUNT_REQUIRE_SCHEDULE_HEAD", false)
	if err != nil {
		return cfg, err
	}
	cfg.StrictPagination, err = envBool("SHUNT_STRICT_PAGINATION", false)
	if err != nil {
		return cfg, err
	}
	cfg.Required, err = forge.ParseRequiredChecks(os.Getenv("SHUNT_REQUIRED_WORKFLOWS"), os.Getenv("SHUNT_REQUIRED_JOBS"))
	if err != nil {
		return cfg, err
	}
	if workflow := strings.TrimSpace(os.Getenv("SHUNT_INFRA_WORKFLOW")); workflow != "" || os.Getenv("SHUNT_INFRA_THRESHOLD") != "" || os.Getenv("SHUNT_INFRA_COOLDOWN") != "" {
		threshold, countErr := strconv.Atoi(env("SHUNT_INFRA_THRESHOLD", "3"))
		cooldown, durationErr := time.ParseDuration(env("SHUNT_INFRA_COOLDOWN", "10m"))
		if countErr != nil || durationErr != nil {
			return cfg, errors.New("invalid infrastructure budget")
		}
		cfg.Required, err = cfg.Required.WithInfrastructure(workflow, threshold, cooldown)
		if err != nil {
			return cfg, err
		}
	}
	cfg.Required, err = cfg.Required.WithAlternatives(os.Getenv("SHUNT_GATE_ALTERNATIVES"))
	if err != nil {
		return cfg, err
	}
	cfg.RatePerSecond, err = strconv.ParseFloat(env("SHUNT_FORGE_RATE_PER_SECOND", strconv.FormatFloat(cfg.RatePerSecond, 'f', -1, 64)), 64)
	if err != nil {
		return cfg, errors.New("invalid SHUNT_FORGE_RATE_PER_SECOND")
	}
	cfg.RateBurst, err = strconv.Atoi(env("SHUNT_FORGE_RATE_BURST", strconv.Itoa(cfg.RateBurst)))
	if err != nil {
		return cfg, errors.New("invalid SHUNT_FORGE_RATE_BURST")
	}
	cfg.RetryInitial, err = time.ParseDuration(env("SHUNT_FORGE_RETRY_INITIAL", cfg.RetryInitial.String()))
	if err != nil {
		return cfg, errors.New("invalid SHUNT_FORGE_RETRY_INITIAL")
	}
	cfg.RetryMax, err = time.ParseDuration(env("SHUNT_FORGE_RETRY_MAX", cfg.RetryMax.String()))
	if err != nil {
		return cfg, errors.New("invalid SHUNT_FORGE_RETRY_MAX")
	}
	cfg.RetryAttempts, err = strconv.Atoi(env("SHUNT_FORGE_RETRY_ATTEMPTS", strconv.Itoa(cfg.RetryAttempts)))
	if err != nil {
		return cfg, errors.New("invalid SHUNT_FORGE_RETRY_ATTEMPTS")
	}
	cfg.OutageInitial, err = time.ParseDuration(env("SHUNT_FORGE_OUTAGE_INITIAL", cfg.OutageInitial.String()))
	if err != nil {
		return cfg, errors.New("invalid SHUNT_FORGE_OUTAGE_INITIAL")
	}
	cfg.OutageMax, err = time.ParseDuration(env("SHUNT_FORGE_OUTAGE_MAX", cfg.OutageMax.String()))
	if err != nil {
		return cfg, errors.New("invalid SHUNT_FORGE_OUTAGE_MAX")
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func queueLimits() (int, time.Duration, time.Duration, error) {
	batch, err := strconv.Atoi(env("SHUNT_MAX_BATCH", "0"))
	if err != nil || batch < 0 {
		return 0, 0, 0, errors.New("SHUNT_MAX_BATCH must be a nonnegative integer")
	}
	poll, err := time.ParseDuration(env("SHUNT_POLL_INTERVAL", "10s"))
	if err != nil || poll <= 0 {
		return 0, 0, 0, errors.New("SHUNT_POLL_INTERVAL must be positive")
	}
	timeout, err := time.ParseDuration(env("SHUNT_GATE_TIMEOUT", "0"))
	if err != nil || timeout < 0 {
		return 0, 0, 0, errors.New("SHUNT_GATE_TIMEOUT must be a nonnegative duration")
	}
	return batch, poll, timeout, nil
}

func queueLeaseTTLFromEnv() (time.Duration, error) {
	ttl, err := time.ParseDuration(env("SHUNT_QUEUE_LEASE_TTL", "45s"))
	if err != nil {
		return 0, errors.New("invalid SHUNT_QUEUE_LEASE_TTL")
	}
	if ttl < time.Microsecond {
		return 0, errors.New("SHUNT_QUEUE_LEASE_TTL must be at least one microsecond")
	}
	return ttl, nil
}

func newLeaseHolderID() (string, error) {
	var raw [16]byte
	if _, err := cryptorand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate queue lease holder ID: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

func newLogger(w io.Writer) (*slog.Logger, error) {
	level := slog.LevelInfo
	var err error
	switch strings.ToLower(strings.TrimSpace(os.Getenv("SHUNT_LOG_LEVEL"))) {
	case "", "info":
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		err = errors.New("SHUNT_LOG_LEVEL must be debug, info, warn, or error")
	}
	// Keep a working JSON logger for startup errors.
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})), err
}

var version = "dev"

func validForgeBase(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Hostname() != "" && (u.Scheme == "http" || u.Scheme == "https") &&
		u.User == nil && u.RawQuery == "" && !u.ForceQuery && !strings.Contains(raw, "#")
}

func main() {
	if len(os.Args) > 1 {
		// The single JSON argument form of explain still uses operator controls.
		if os.Args[1] == "history" || os.Args[1] == "explain" && len(os.Args) != 3 {
			if err := readReport(context.Background(), os.Args[1], os.Args[2:], os.Stdout); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		}
		switch os.Args[1] {
		case "import-holds":
			if len(os.Args) != 3 || strings.TrimSpace(os.Getenv("SHUNT_POSTGRES_DSN")) == "" {
				fmt.Fprintln(os.Stderr, "usage: set SHUNT_POSTGRES_DSN and run shunt import-holds <file>")
				os.Exit(1)
			}
			if err := importHolds(context.Background(), os.Args[2]); err != nil {
				fmt.Fprintln(os.Stderr, "hold import failed:", logging.Error(err))
				os.Exit(1)
			}
			return
		case "dry-run", "explain", "reset-budget", "drain", "resume", "run-now", "hold", "unhold", "holds", "cancel", "cancel-hold", "resolve-cancel":
			if err := runControl(os.Args[1:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		}
	}
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println("shunt", version)
		return
	}
	baseLogger, err := newLogger(os.Stdout)
	slog.SetDefault(baseLogger)
	logger := baseLogger.With("component", "main")
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	instance := os.Getenv("SHUNT_INSTANCE")
	if instance == "" {
		fatal(logger, "SHUNT_INSTANCE required")
	}
	publicURL := env("SHUNT_PUBLIC_URL", instance)
	if !validForgeBase(instance) || !validForgeBase(publicURL) {
		fatal(logger, "SHUNT_INSTANCE and SHUNT_PUBLIC_URL must be HTTP(S) base URLs without credentials, query or fragment")
	}
	token := os.Getenv("SHUNT_TOKEN")
	if token == "" {
		fatal(logger, "SHUNT_TOKEN required")
	}
	botUser := env("SHUNT_BOT_USER", "mq-bot")
	botEmail := env("SHUNT_BOT_EMAIL", botUser+"@noreply.invalid")
	statusCtx := env("SHUNT_STATUS_CONTEXT", "merge-queue")
	if !repoconfig.ValidStatusContext(statusCtx) {
		fatal(logger, "SHUNT_STATUS_CONTEXT must be a nonempty literal name")
	}
	mergeStyle, err := normalizeMergeStyle(env("SHUNT_MERGE_STYLE", "merge"))
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	stagingTimeout, err := time.ParseDuration(env("SHUNT_STAGING_TIMEOUT", "15m"))
	if err != nil || stagingTimeout <= 0 {
		fatal(logger, "SHUNT_STAGING_TIMEOUT must be a positive duration")
	}
	maxBatch, interval, gateTimeout, err := queueLimits()
	if err != nil {
		fatal(logger, "bad queue limits", "error", err)
	}
	batchTarget, err := strconv.Atoi(env("SHUNT_BATCH_TARGET", "0"))
	if err != nil || batchTarget < 0 {
		fatal(logger, "bad SHUNT_BATCH_TARGET")
	}
	bisectFanout, err := strconv.Atoi(env("SHUNT_BISECT_FANOUT", "1"))
	if err != nil || bisectFanout < 1 {
		fatal(logger, "bad SHUNT_BISECT_FANOUT")
	}
	var policy engine.Policy
	policy.UnscheduledTTL, err = time.ParseDuration(env("SHUNT_UNSCHEDULED_TTL", "0"))
	if err != nil || policy.UnscheduledTTL < 0 || policy.UnscheduledTTL > time.Minute {
		fatal(logger, "bad SHUNT_UNSCHEDULED_TTL: expected a duration between 0 and 1m")
	}
	if policy.UnscheduledTTL > 0 {
		policy.ScheduleVersion = new(atomic.Uint64)
	}
	policy.StaleWorkflows = strings.TrimSpace(os.Getenv("SHUNT_CANCEL_STALE_WORKFLOWS"))
	policy.RequeueCancelled, err = envBool("SHUNT_REQUEUE_CANCELLED", false)
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	policy.RejectBouncedHeads, err = envBool("SHUNT_REJECT_BOUNCED_HEADS", false)
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	policy.Dependencies, err = envBool("SHUNT_PR_DEPENDENCIES", false)
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	policy.ExternalMerger, err = envBool("SHUNT_EXTERNAL_MERGER", false)
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	policy.VerifyMergeTrees, err = envBool("SHUNT_VERIFY_MERGE_TREES", false)
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	queueComments, err := envBool("SHUNT_QUEUE_COMMENTS", false)
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	webhookURL := strings.TrimSpace(os.Getenv("SHUNT_WEBHOOK_URL"))
	webhookSecret := os.Getenv("SHUNT_WEBHOOK_SECRET")
	batchLinger, err := time.ParseDuration(env("SHUNT_BATCH_LINGER", "0"))
	if err != nil || batchLinger < 0 {
		fatal(logger, "bad SHUNT_BATCH_LINGER")
	}
	forgeCfg, err := forgeConfigFromEnv()
	if err != nil {
		fatal(logger, "forge client config error", "error", err)
	}
	leaseTTL, err := queueLeaseTTLFromEnv()
	if err != nil {
		fatal(logger, "config error", "error", err)
	}
	leaseHolderID, err := newLeaseHolderID()
	if err != nil {
		fatal(logger, "queue lease setup error", "error", logging.Error(err))
	}

	metricsCollector := metrics.New()
	checkpointStore, err := openCheckpointStore(ctx, logger)
	if err != nil {
		fatal(logger, "checkpoint store error", "error", logging.Error(err))
	}
	if checkpointStore != nil {
		defer checkpointStore.Close()
	}
	var queueLease engine.QueueLease
	if checkpointStore != nil {
		queueLease, _ = checkpointStore.(engine.QueueLease)
	}
	wake := make(chan struct{}, 1)
	webhook := webhookConfig{
		Version: policy.ScheduleVersion,
		Secret:  webhookSecret,
		Wake:    wakeReconcile(wake),
		Logger:  baseLogger.With("component", "webhook"),
	}

	webhook.Comments, err = envBool("SHUNT_HOLD_COMMENTS", false)
	if err != nil || webhook.Comments && webhook.Secret == "" {
		fatal(logger, "hold comments require a hold database and signed webhooks")
	}
	forgeCfg.HoldComments = webhook.Comments
	fc, err := forge.NewWithConfig(instance, token, forgeCfg)
	if err != nil {
		fatal(logger, "forge client config error", "error", err)
	}
	maxConcurrentReconciles, err := strconv.Atoi(env("SHUNT_MAX_CONCURRENT_RECONCILES", "1"))
	if err != nil || maxConcurrentReconciles < 1 {
		fatal(logger, "bad SHUNT_MAX_CONCURRENT_RECONCILES: must be a positive integer")
	}

	webhook.Controls, err = openControls(fc, botUser, policy.StaleWorkflows, webhook.Wake, checkpointStore, leaseHolderID)
	if err != nil {
		fatal(logger, "hold configuration failed", "error", logging.Error(err))
	}
	if webhook.Comments && webhook.Controls == nil {
		fatal(logger, "hold comments require a hold database")
	}
	if webhook.Controls == nil && forgeCfg.Required != nil && forgeCfg.Required.Threshold > 0 {
		fatal(logger, "infrastructure budget requires operator storage")
	}
	if webhook.Controls != nil {
		policy.Holds = webhook.Controls.store
		if r := forgeCfg.Required; r != nil {
			policy.Holds.InfraThreshold, policy.Holds.Cooldown = r.Threshold, r.Cooldown
		}
		defer policy.Holds.Close()
		if err := configureHoldEvents(ctx, policy.Holds); err != nil {
			fatal(logger, "invalid hold event configuration")
		}
	}
	mux := newHTTPMux(metricsCollector, webhook)
	reports, err := reportsFromEnv(mux)
	if err != nil {
		fatal(logger, "report configuration failed", "error", err)
	}
	queueLabels := queueLabelsFromEnv()
	if topic := os.Getenv("SHUNT_TOPIC"); topic != "" {
		mgr := manager.New(fc, manager.Config{
			Topic: topic, StatusCtx: statusCtx, MergeStyle: mergeStyle, MaxBatch: maxBatch, BatchLinger: batchLinger, BatchTarget: batchTarget, BisectFanout: bisectFanout, QueueComments: queueComments,
			Policy:      policy,
			Reports:     reports,
			QueueLabels: &queueLabels,
			GateTimeout: gateTimeout, StageTimeout: stagingTimeout, WebhookURL: webhookURL, WebhookSecret: webhookSecret,
			InstanceURL: instance, PublicURL: publicURL, Token: token, BotUser: botUser, BotEmail: botEmail,
			Metrics: metricsCollector, Checkpoint: checkpointStore, Lease: queueLease, LeaseHolderID: leaseHolderID, LeaseTTL: leaseTTL,
			Logger:                  baseLogger,
			EngineLogger:            baseLogger,
			MaxConcurrentReconciles: maxConcurrentReconciles,
		})
		defer mgr.Close()
		logger.Info("multi-repo mode", "event", "startup", "topic", topic, "interval", interval)
		if err := runDaemon(ctx, baseLogger, env("SHUNT_LISTEN", ":8080"), mux, interval, wake, func(ctx context.Context) {
			if err := mgr.Refresh(ctx); err != nil && !errors.Is(err, forge.ErrUnavailable) {
				logger.Error("discovery failed", "event", "discovery_failed", "error", logging.Error(err))
			}
			mgr.Tick(ctx)
		}); err != nil {
			fatal(logger, "daemon failed", "error", logging.Error(err))
		}
		return
	}

	// Single-repo mode.
	parts := strings.SplitN(os.Getenv("SHUNT_REPO"), "/", 2)
	if len(parts) != 2 {
		fatal(logger, "set SHUNT_TOPIC or SHUNT_REPO")
	}
	owner, repo := parts[0], parts[1]
	base := env("SHUNT_BASE", "main")
	settings := repoconfig.Settings{
		Base: base, StatusCtx: statusCtx, MergeStyle: mergeStyle, MaxBatch: maxBatch, BatchLinger: batchLinger, BatchTarget: batchTarget, BisectFanout: bisectFanout,
	}
	configSource := "default"
	if data, err := fc.ReadFile(ctx, owner, repo, base, repoconfig.FileName); errors.Is(err, forge.ErrNotFound) {
		// No per-repo config; keep global defaults.
	} else if err != nil {
		fatal(logger, "repo config read failed", "owner", owner, "repo", repo, "path", repoconfig.FileName, "error", logging.Error(err))
	} else if settings, err = repoconfig.Apply(data, settings); err != nil {
		fatal(logger, "repo config invalid", "owner", owner, "repo", repo, "path", repoconfig.FileName, "error", logging.Error(err))
	} else {
		configSource = "repo"
	}
	base = settings.Base
	queueLogger := logger.With("owner", owner, "repo", repo, "base", base)
	if changed, err := fc.EnsureStagingBranchProtection(ctx, owner, repo, base, botUser); err != nil {
		fatal(queueLogger, "ensure staging branch protection failed", "error", logging.Error(err))
	} else if changed {
		queueLogger.Info("staging branch protection configured", "event", "staging_protection_configured")
	}
	if changed, err := fc.EnsureWebhook(ctx, owner, repo, webhookURL, webhookSecret); err != nil {
		fatal(queueLogger, "ensure webhook failed", "error", logging.Error(err))
	} else if changed {
		queueLogger.Info("webhook configured", "event", "webhook_configured")
	}
	cloneURL := strings.TrimRight(instance, "/") + "/" + owner + "/" + repo + ".git"
	st := gitops.NewStager(cloneURL, botUser, token, botUser, botEmail)
	st.Timeout = stagingTimeout
	eng := engine.New(engine.Config{
		Owner: owner, Repo: repo, Base: base,
		StatusCtx: settings.StatusCtx, MergeStyle: settings.MergeStyle, MaxBatch: settings.MaxBatch, BatchLinger: settings.BatchLinger, BatchTarget: settings.BatchTarget, BisectFanout: settings.BisectFanout, QueueComments: queueComments, BotUser: botUser,
		Policy:        policy,
		Reports:       reports,
		QueueLabels:   &queueLabels,
		GateTimeout:   gateTimeout,
		ConfigSource:  configSource,
		StagingBranch: "mq/" + base + "/staging", InstanceURL: instance, PublicURL: publicURL,
		Metrics: metricsCollector, Checkpoint: checkpointStore, Lease: queueLease, LeaseHolderID: leaseHolderID, LeaseTTL: leaseTTL, Logger: baseLogger,
	}, fc, st)
	eng.DiagnoseBaseProtection(ctx)
	queueLogger.Info("single-repo mode", "event", "startup", "interval", interval)
	defer eng.StopLabels()
	stopIdle := func() {}
	defer func() { stopIdle() }()
	if err := runDaemon(ctx, baseLogger, env("SHUNT_LISTEN", ":8080"), mux, interval, wake, func(ctx context.Context) {
		stopIdle()
		if err := eng.Reconcile(ctx); err != nil && !errors.Is(err, forge.ErrUnavailable) {
			queueLogger.Error("reconcile failed", "event", "reconcile_failed", "error", logging.Error(err))
		}
		stopIdle = eng.RenewWhileIdle(ctx)
	}); err != nil {
		fatal(logger, "daemon failed", "error", logging.Error(err))
	}
}

func fatal(logger *slog.Logger, msg string, args ...any) {
	logger.With("event", "fatal").Error(msg, args...)
	os.Exit(1)
}

type checkpointStoreCloser interface {
	engine.CheckpointStore
	Close() error
}

type postgresCheckpointStore struct {
	*checkpointpostgres.Store
	db *sql.DB
}

func (s *postgresCheckpointStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func importHolds(ctx context.Context, path string) error {
	cp, err := openCheckpointStore(ctx, slog.Default())
	if err != nil {
		return err
	}
	defer cp.Close()
	dst, err := hold.OpenPostgres(cp.(*postgresCheckpointStore).db, "offline-import", 0)
	if err != nil {
		return err
	}
	return dst.Import(ctx, path)
}

func openCheckpointStore(ctx context.Context, logger *slog.Logger) (checkpointStoreCloser, error) {
	path := strings.TrimSpace(os.Getenv("SHUNT_STATE_PATH"))
	dsn := strings.TrimSpace(os.Getenv("SHUNT_POSTGRES_DSN"))
	if path != "" && dsn != "" {
		return nil, fmt.Errorf("set only one of SHUNT_STATE_PATH or SHUNT_POSTGRES_DSN")
	}
	if path == "" && dsn == "" {
		return nil, nil
	}
	if dsn != "" {
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			return nil, fmt.Errorf("open SHUNT_POSTGRES_DSN: %w", err)
		}
		configurePostgresDB(db)
		store := checkpointpostgres.New(db, "")
		startupCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if err := db.PingContext(startupCtx); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("ping SHUNT_POSTGRES_DSN: %w", err)
		}
		if err := store.ApplyMigrations(startupCtx); err != nil {
			_ = db.Close()
			return nil, err
		}
		logger.Info("using postgres queue state", "event", "checkpoint_store_opened")
		return &postgresCheckpointStore{Store: store, db: db}, nil
	}
	store, err := checkpointbolt.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open SHUNT_STATE_PATH: %w", err)
	}
	logger.Info("using bbolt queue state", "event", "checkpoint_store_opened")
	return store, nil
}

func configurePostgresDB(db *sql.DB) {
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)
	db.SetConnMaxIdleTime(5 * time.Minute)
}

func runDaemon(ctx context.Context, logger *slog.Logger, addr string, handler http.Handler, interval time.Duration, wake <-chan struct{}, reconcile func(context.Context)) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen HTTP: %w", err)
	}
	errc := make(chan error, 1)
	go func() {
		errc <- serveHealth(ctx, logger.With("component", "http"), listener, handler)
		stop()
	}()

	// Stop scheduling immediately, but let the current pass checkpoint before
	// canceling its work. Join both users of the stores before closing them.
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	context.AfterFunc(ctx, func() { time.AfterFunc(20*time.Second, cancel) })
	err = runReconcileLoop(ctx, interval, wake, func(context.Context) { reconcile(work) })
	if serverErr := <-errc; serverErr != nil {
		return serverErr
	}
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

type serverLifetime struct{}

func serveHealth(ctx context.Context, logger *slog.Logger, listener net.Listener, handler http.Handler) error {
	ctx, stop := context.WithCancel(ctx)
	var active sync.RWMutex
	server := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      routeTimeout + time.Minute,
		IdleTimeout:       time.Minute,
		BaseContext:       func(net.Listener) context.Context { return context.WithValue(ctx, serverLifetime{}, ctx) },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			active.RLock()
			defer active.RUnlock()
			if ctx.Err() != nil {
				http.Error(w, "shutting down", http.StatusServiceUnavailable)
				return
			}
			handler.ServeHTTP(w, r)
		}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Warn("HTTP shutdown failed", "event", "http_shutdown_failed", "error", logging.Error(err))
			// Close interrupts stalled reads. Wait for handlers that may
			// still be withdrawing a request before closing the stores.
			_ = server.Close()
			active.Lock()
			active.Unlock()
		}
	}()

	logger.Info("HTTP listener started", "event", "http_started", "addr", listener.Addr().String())
	err := server.Serve(listener)
	stop()
	<-done
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve HTTP: %w", err)
	}
	return nil
}

func newHTTPMux(metricsCollector *metrics.Collector, webhook webhookConfig) *http.ServeMux {
	if metricsCollector == nil {
		metricsCollector = metrics.New()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.Handle("/metrics", metricsCollector.Handler())
	mux.Handle("/status", metricsCollector.StatusHandler())
	mux.Handle("/status.html", metricsCollector.StatusPageHandler())
	if webhook.Controls != nil {
		mux.Handle("/api/v1/holds", webhook.Controls)
	}
	mux.HandleFunc("/webhook", webhook.handler)
	return mux
}

type webhookConfig struct {
	Version  *atomic.Uint64
	Comments bool
	Controls *controls
	Secret   string
	Wake     func()
	Logger   *slog.Logger
}

func (c webhookConfig) handler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}
	if c.Secret != "" && !validWebhookSignature(c.Secret, body, r.Header) {
		http.Error(w, "invalid webhook signature", http.StatusUnauthorized)
		return
	}

	event := webhookEvent(r.Header)
	if event == "" {
		http.Error(w, "missing webhook event header", http.StatusBadRequest)
		return
	}
	if event == "issue_comment" && c.Comments && c.Controls != nil && c.Secret != "" {
		// A verified delivery can outlive the sender, but not daemon shutdown.
		parent, ok := r.Context().Value(serverLifetime{}).(context.Context)
		if !ok {
			parent = context.Background()
		}
		ctx, cancel := context.WithTimeout(parent, routeTimeout+30*time.Second)
		defer cancel()
		c.Controls.comment(ctx, w, body)
		return
	}
	if !webhookWakes(event) {
		c.logger().Debug("webhook ignored", "event", "webhook_ignored")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("ignored\n"))
		return
	}
	if c.Wake == nil {
		http.Error(w, "webhook wake unavailable", http.StatusServiceUnavailable)
		return
	}
	if c.Version != nil && (event == "auto_merge_pull_request" || event == "pull_request" || event == "pull_request_sync") {
		c.Version.Add(1)
	}
	c.Wake()
	c.logger().Info("webhook wake requested", "event", "webhook_received", "webhook_event", event)
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte("wake\n"))
}

func (c webhookConfig) logger() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}
	return slog.Default().With("component", "webhook")
}

func webhookEvent(h http.Header) string {
	for _, name := range []string{"X-Forgejo-Event", "X-Gitea-Event"} {
		if v := strings.TrimSpace(h.Get(name)); v != "" {
			return strings.ToLower(v)
		}
	}
	return ""
}

func webhookWakes(event string) bool {
	switch strings.ToLower(strings.TrimSpace(event)) {
	case "auto_merge_pull_request", "pull_request", "pull_request_sync", "push", "status":
		return true
	case "pull_request_review_approved", "pull_request_review_rejected", "pull_request_review_comment":
		return true
	default:
		return false
	}
}

func validWebhookSignature(secret string, body []byte, h http.Header) bool {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	want := mac.Sum(nil)
	for _, header := range []string{"X-Forgejo-Signature", "X-Gitea-Signature", "X-Hub-Signature-256"} {
		got := strings.TrimSpace(h.Get(header))
		got = strings.TrimPrefix(got, "sha256=")
		if got == "" {
			continue
		}
		decoded, err := hex.DecodeString(got)
		if err != nil {
			continue
		}
		if hmac.Equal(decoded, want) {
			return true
		}
	}
	return false
}

func wakeReconcile(wake chan<- struct{}) func() {
	return func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

func runReconcileLoop(ctx context.Context, interval time.Duration, wake <-chan struct{}, reconcile func(context.Context)) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		reconcile(ctx)
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-timer.C:
		case <-wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			drainWake(wake)
		}
	}
}

func drainWake(wake <-chan struct{}) {
	for {
		select {
		case <-wake:
		default:
			return
		}
	}
}

func normalizeMergeStyle(style string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(style)) {
	case "", "merge", "merge-commit", "merge_commit":
		return "merge", nil
	case "squash":
		return "squash", nil
	case "rebase":
		return "rebase", nil
	default:
		return "", errors.New("unsupported SHUNT_MERGE_STYLE: use merge, squash, or rebase")
	}
}
