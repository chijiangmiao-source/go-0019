package store

import (
	"context"
	"database/sql"
	"fmt"
	"sync"

	"geo-link-key-rotation-control/internal/apperr"

	_ "modernc.org/sqlite"
)

// Store is the SQLite transaction boundary for all durable protocol state.
type Store struct {
	db      *sql.DB
	faults  *FaultInjector
	writeMu sync.Mutex
}

// TransactionRunner is the injectable atomic-write boundary implemented by Store.
type TransactionRunner interface {
	RunTransaction(context.Context, string, func(*sql.Tx) error) error
}

// FaultInjector provides deterministic one-shot storage failure boundaries.
type FaultInjector struct {
	mu     sync.Mutex
	points map[string]int
}

func NewFaultInjector() *FaultInjector {
	return &FaultInjector{points: make(map[string]int)}
}

func (f *FaultInjector) FailNext(point string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.points[point]++
}

func (f *FaultInjector) check(point string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.points[point] > 0 {
		f.points[point]--
		return apperr.New(apperr.StorageFailure, "injected failure at "+point)
	}
	return nil
}

func Open(ctx context.Context, path string, faults *FaultInjector) (*Store, error) {
	if path == "" {
		return nil, apperr.New(apperr.InvalidRequest, "database path is required")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, apperr.Wrap(apperr.StorageFailure, "open SQLite", err)
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)
	for _, pragma := range []string{
		"PRAGMA foreign_keys = ON",
		"PRAGMA journal_mode = WAL",
		"PRAGMA busy_timeout = 5000",
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			_ = db.Close()
			return nil, apperr.Wrap(apperr.StorageFailure, "configure SQLite", err)
		}
	}
	if faults == nil {
		faults = NewFaultInjector()
	}
	s := &Store{db: db, faults: faults}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, apperr.Wrap(apperr.StorageFailure, "migrate SQLite", err)
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

// RunTransaction executes fn atomically and maps begin/commit failures to stable errors.
func (s *Store) RunTransaction(ctx context.Context, point string, fn func(*sql.Tx) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.faults.check(point); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return apperr.Wrap(apperr.StorageFailure, "begin transaction", err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := s.faults.check(point + ".commit"); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return apperr.Wrap(apperr.StorageFailure, fmt.Sprintf("commit %s", point), err)
	}
	return nil
}

var _ TransactionRunner = (*Store)(nil)
