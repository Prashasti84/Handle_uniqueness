// Command server runs the handle uniqueness service.
//
//	go run ./cmd/server                                   # all in memory
//	go run ./cmd/server -redis localhost:6379             # Bloom filters + taken-cache in Redis
//	go run ./cmd/server -store dynamodb -dynamo-endpoint http://localhost:8000 -create-tables
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"handleuniq/internal/api"
	"handleuniq/internal/bloom"
	"handleuniq/internal/cache"
	"handleuniq/internal/handles"
	"handleuniq/internal/resp"
	"handleuniq/internal/store"
)

func main() {
	var (
		addr         = flag.String("addr", ":8080", "listen address")
		storeKind    = flag.String("store", "memory", "source of truth: memory | dynamodb")
		dynEndpoint  = flag.String("dynamo-endpoint", "", "DynamoDB endpoint (empty = AWS regional endpoint)")
		region       = flag.String("region", envOr("AWS_REGION", "us-east-1"), "AWS region")
		tablePrefix  = flag.String("table-prefix", "", "prefix for the handles/accounts table names")
		createTables = flag.Bool("create-tables", false, "create DynamoDB tables if missing (local dev)")
		redisAddr    = flag.String("redis", "", "Redis address for Bloom filters + taken-cache (empty = in-process)")
		expected     = flag.Uint64("expected-keys", 10_000_000, "expected keys per filter (production: 15e9)")
		fp           = flag.Float64("fp", 0.001, "Bloom filter false-positive rate")
		shards       = flag.Int("shards", 1024, "Bloom filter shards")
		seed         = flag.String("bloom-seed", envOr("BLOOM_SEED", "dev-seed-change-me"), "secret Bloom hash seed")
		noRateLimit  = flag.Bool("no-rate-limit", false, "disable per-client rate limits (load tests, race demo)")
	)
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Source of truth.
	var st store.Store
	switch *storeKind {
	case "memory":
		st = store.NewMemory()
	case "dynamodb":
		d := store.NewDynamoFromEnv(*dynEndpoint, *region, *tablePrefix)
		if *createTables {
			if err := d.CreateTables(ctx); err != nil {
				fatal(log, "create tables", err)
			}
		}
		st = d
	default:
		fatal(log, "flags", fmt.Errorf("unknown -store %q", *storeKind))
	}

	// Fast path: Bloom filters and taken-cache.
	params := bloom.Plan(*expected, *fp, *shards, *seed)
	var users, emails bloom.Filter
	var shared cache.Taken
	if *redisAddr != "" {
		rc := resp.New(*redisAddr, 64)
		defer rc.Close()
		if _, err := rc.Do(ctx, "PING"); err != nil {
			fatal(log, "redis", err)
		}
		users = bloom.NewRedis(rc, "u", 1, params)
		emails = bloom.NewRedis(rc, "e", 1, params)
		shared = cache.NewRedis(rc)
	} else {
		users, emails = bloom.NewLocal(params), bloom.NewLocal(params)
	}
	log.Info("bloom filter plan", "shards", params.Shards, "k", params.K,
		"MB_per_filter", params.TotalBytes()/1e6, "fp", *fp)

	svc := handles.New(handles.DefaultConfig(), handles.Deps{Store: st, Usernames: users, Emails: emails, Shared: shared, Logger: log})

	// Checks work immediately (falling back to the DB); the Bloom fast path
	// switches on once warm.
	go func() {
		if err := svc.WarmBloom(ctx); err != nil {
			log.Error("bloom warm-up failed; serving from cache + db only", "err", err)
		}
	}()

	srv := &http.Server{Addr: *addr, Handler: api.New(svc, log, !*noRateLimit).Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	log.Info("listening", "addr", *addr, "store", *storeKind, "redis", *redisAddr != "")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fatal(log, "server", err)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func fatal(log *slog.Logger, what string, err error) {
	log.Error(what, "err", err)
	os.Exit(1)
}
