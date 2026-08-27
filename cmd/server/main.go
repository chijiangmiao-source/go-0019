package main

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"geo-link-key-rotation-control/internal/coordinator"
	"geo-link-key-rotation-control/internal/proposal"
	"geo-link-key-rotation-control/internal/protocol"
	"geo-link-key-rotation-control/internal/rotation"
	"geo-link-key-rotation-control/internal/store"
)

type options struct {
	address        string
	database       string
	publicKey      string
	testClock      bool
	initialSlot    int64
	checkOnly      bool
	printDevKey    bool
	workers        int
	maxAttempts    int
	requestTimeout time.Duration
}

func parseOptions() options {
	var opts options
	flag.StringVar(&opts.address, "address", "127.0.0.1:8080", "HTTP listen address")
	flag.StringVar(&opts.database, "db", "rotation.db", "SQLite database path or URI")
	flag.StringVar(&opts.publicKey, "public-key", "", "base64 Ed25519 proposal verification key (or GEO_ROTATION_PUBLIC_KEY)")
	flag.BoolVar(&opts.testClock, "test-clock", false, "enable deterministic clock and its admin endpoint")
	flag.Int64Var(&opts.initialSlot, "initial-slot", 1, "initial logical slot when -test-clock is enabled")
	flag.BoolVar(&opts.checkOnly, "check", false, "migrate, verify recovery state, then exit")
	flag.BoolVar(&opts.printDevKey, "print-dev-public-key", false, "print the deterministic local-development public key and exit")
	flag.IntVar(&opts.workers, "workers", 4, "maximum concurrent device calls")
	flag.IntVar(&opts.maxAttempts, "max-attempts", 3, "maximum preinstall attempts per device")
	flag.DurationVar(&opts.requestTimeout, "device-timeout", 2*time.Second, "per-device protocol call timeout")
	flag.Parse()
	return opts
}

func developmentPublicKey() ed25519.PublicKey {
	seed := sha256.Sum256([]byte("geo-link-key-rotation-control/local-development-key/v1"))
	privateKey := ed25519.NewKeyFromSeed(seed[:])
	return append(ed25519.PublicKey(nil), privateKey.Public().(ed25519.PublicKey)...)
}

func decodePublicKey(value string, logger *slog.Logger) (ed25519.PublicKey, error) {
	if value == "" {
		value = os.Getenv("GEO_ROTATION_PUBLIC_KEY")
	}
	if value == "" {
		logger.Warn("using deterministic development verification key; configure -public-key in production")
		return developmentPublicKey(), nil
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(value))
	if err != nil || len(decoded) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("public key must be base64 encoding of %d Ed25519 bytes", ed25519.PublicKeySize)
	}
	return ed25519.PublicKey(decoded), nil
}

func run() error {
	opts := parseOptions()
	if opts.printDevKey {
		fmt.Println(base64.StdEncoding.EncodeToString(developmentPublicKey()))
		return nil
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	publicKey, err := decodePublicKey(opts.publicKey, logger)
	if err != nil {
		return err
	}
	verifier, err := proposal.NewEd25519V1(publicKey)
	if err != nil {
		return err
	}
	validator := proposal.NewValidator([]proposal.SignatureVerifier{verifier})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	repository, err := store.Open(ctx, opts.database, nil)
	if err != nil {
		return err
	}
	defer repository.Close()

	var clock rotation.Clock = rotation.SystemClock{}
	if opts.testClock {
		clock = rotation.NewManualClock(opts.initialSlot)
	}
	transport := coordinator.NewMemoryTransport()
	service := coordinator.New(repository, validator, clock, transport, coordinator.Config{
		HolderID: "server-" + fmt.Sprint(os.Getpid()), ActivationConcurrency: opts.workers,
		LeaseTTLSlots: 5, Dispatcher: coordinator.DispatcherConfig{
			Concurrency: opts.workers, MaxAttempts: opts.maxAttempts,
			RetrySlots: 1, CallTimeout: opts.requestTimeout,
		},
	})
	if err := service.Recover(ctx); err != nil {
		return fmt.Errorf("recover durable rotation state: %w", err)
	}
	if opts.checkOnly {
		logger.Info("database schema and durable state verified", "database", opts.database)
		return nil
	}

	handler := protocol.NewServer(service, clock, opts.testClock, logger).Handler()
	httpServer := &http.Server{
		Addr: opts.address, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 1 << 20,
	}
	serveErrors := make(chan error, 1)
	go func() {
		logger.Info("rotation control service listening", "address", opts.address,
			"database", opts.database, "test_clock", opts.testClock)
		serveErrors <- httpServer.ListenAndServe()
	}()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("graceful HTTP shutdown: %w", err)
		}
		return nil
	case err := <-serveErrors:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "server:", err)
		os.Exit(1)
	}
}
