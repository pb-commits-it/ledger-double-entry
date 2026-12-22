package sqlite

import (
	"context"
	"database/sql"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

// Store implements ledger.Engine backed by SQLite in WAL mode.
type Store struct {
	db *sql.DB
}

func Open(_ context.Context, _ string) (*Store, error) {
	return &Store{}, nil
}

func (s *Store) DB() *sql.DB { return s.db }

func (s *Store) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *Store) CreateAccount(_ context.Context, _ ledger.CreateAccountReq) (ledger.Account, error) {
	return ledger.Account{}, ledger.ErrNotImplemented
}

func (s *Store) PostTransfer(_ context.Context, _ ledger.PostCommand) (ledger.JournalEntry, error) {
	return ledger.JournalEntry{}, ledger.ErrNotImplemented
}

func (s *Store) PlaceHold(_ context.Context, _ ledger.HoldCommand) (ledger.Hold, error) {
	return ledger.Hold{}, ledger.ErrNotImplemented
}

func (s *Store) CaptureHold(_ context.Context, _ ledger.CaptureCommand) (ledger.JournalEntry, error) {
	return ledger.JournalEntry{}, ledger.ErrNotImplemented
}

func (s *Store) VoidHold(_ context.Context, _, _, _ string) (ledger.JournalEntry, error) {
	return ledger.JournalEntry{}, ledger.ErrNotImplemented
}

func (s *Store) SweepExpiredHolds(_ context.Context, _ time.Time, _ int) (int, error) {
	return 0, ledger.ErrNotImplemented
}

func (s *Store) GetBalance(_ context.Context, _, _ string) (ledger.AccountBalance, error) {
	return ledger.AccountBalance{}, ledger.ErrNotImplemented
}

func (s *Store) VerifyIntegrity(_ context.Context, _ string) (ledger.AuditReceipt, error) {
	return ledger.AuditReceipt{}, ledger.ErrNotImplemented
}
