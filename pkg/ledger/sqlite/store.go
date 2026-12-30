package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

// Store implements ledger.Engine backed by pure-Go SQLite in WAL mode.
type Store struct {
	db        *sql.DB
	writeMu   sync.Mutex
	writeConn *sql.Conn
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	fullDSN, inMem := buildSQLiteDSN(dsn)
	db, err := sql.Open("sqlite", fullDSN)
	if err != nil {
		return nil, fmt.Errorf("sqlite open: %w", err)
	}
	if inMem {
		db.SetMaxOpenConns(8)
		db.SetMaxIdleConns(8)
	} else {
		db.SetMaxOpenConns(16)
		db.SetMaxIdleConns(16)
	}
	s := &Store{db: db}
	if err := s.Migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) DB() *sql.DB { return s.db }

func (s *Store) Close() error {
	s.writeMu.Lock()
	if s.writeConn != nil {
		_ = s.writeConn.Close()
		s.writeConn = nil
	}
	s.writeMu.Unlock()
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Migrate(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, "PRAGMA foreign_keys = ON;"); err != nil {
		return fmt.Errorf("enable foreign_keys: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, schemaDDL); err != nil {
		return fmt.Errorf("apply sqlite schema: %w", err)
	}
	if _, err := s.db.ExecContext(ctx,
		`INSERT OR IGNORE INTO tenant_schema_watermarks (tenant_id, effective_date_enforced_from_seq)
		 SELECT tenant_id, last_seq + 1 FROM tenant_heads`,
	); err != nil {
		return fmt.Errorf("backfill sqlite schema watermarks: %w", err)
	}
	zeroHash := make([]byte, 32)
	if _, err := s.db.ExecContext(ctx,
		`INSERT OR IGNORE INTO tenant_outbox_heads (tenant_id, last_event_seq, last_event_hash)
		 SELECT tenant_id, 0, ? FROM tenant_heads`,
		zeroHash,
	); err != nil {
		return fmt.Errorf("backfill sqlite outbox heads: %w", err)
	}
	return nil
}

func (s *Store) CreateAccount(ctx context.Context, req ledger.CreateAccountReq) (ledger.Account, error) {
	validReq, err := ledger.ValidateCreateAccount(req)
	if err != nil {
		return ledger.Account{}, err
	}
	nowNs := time.Now().UTC().UnixNano()
	zeroHash := make([]byte, 32)
	nonNeg := 0
	if validReq.EnforceNonNegative {
		nonNeg = 1
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO tenant_heads (tenant_id, last_seq, last_hash) VALUES (?, 0, ?) ON CONFLICT(tenant_id) DO NOTHING`,
			validReq.TenantID, zeroHash,
		); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx,
			`INSERT OR IGNORE INTO tenant_schema_watermarks (tenant_id, effective_date_enforced_from_seq)
			 SELECT tenant_id, last_seq + 1 FROM tenant_heads WHERE tenant_id = ?`,
			validReq.TenantID,
		); err != nil {
			return err
		}
		_, err := conn.ExecContext(ctx,
			`INSERT INTO accounts (tenant_id, account_id, name, currency, normal_side, enforce_non_negative, created_ns)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			validReq.TenantID, validReq.AccountID, validReq.Name, validReq.Currency,
			int(validReq.NormalSide), nonNeg, nowNs,
		)
		if isUniqueViolation(err) {
			return ledger.ErrAccountExists
		}
		if err != nil {
			return err
		}
		created := ledger.Account{
			TenantID:           validReq.TenantID,
			AccountID:          validReq.AccountID,
			Name:               validReq.Name,
			Currency:           validReq.Currency,
			NormalSide:         validReq.NormalSide,
			EnforceNonNegative: validReq.EnforceNonNegative,
			CreatedAt:          time.Unix(0, nowNs).UTC(),
		}
		return appendOutboxEventSQLite(ctx, conn, validReq.TenantID, ledger.EventAccountCreated, validReq.AccountID, 0, nowNs, created)
	})
	if err != nil {
		return ledger.Account{}, err
	}

	return ledger.Account{
		TenantID:           validReq.TenantID,
		AccountID:          validReq.AccountID,
		Name:               validReq.Name,
		Currency:           validReq.Currency,
		NormalSide:         validReq.NormalSide,
		EnforceNonNegative: validReq.EnforceNonNegative,
		CreatedAt:          time.Unix(0, nowNs).UTC(),
	}, nil
}

func (s *Store) PostTransfer(ctx context.Context, cmd ledger.PostCommand) (ledger.JournalEntry, error) {
	validCmd, deltas, err := ledger.ValidatePostCommand(cmd)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	reqHash := ledger.ComputeTransferRequestHash(validCmd)

	if entry, ok, err := checkIdempotentJournal(ctx, s.db, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return entry, err
	}

	rawIDs := make([]string, 0, len(deltas))
	for id := range deltas {
		rawIDs = append(rawIDs, id)
	}
	sortedIDs := ledger.CanonicalUniqueAccountIDs(rawIDs)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var result ledger.JournalEntry
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if existing, ok, err := checkIdempotentJournal(ctx, conn, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}
		accts, err := loadAccountsCanonical(ctx, conn, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}
		for _, id := range sortedIDs {
			acct := accts[id]
			if acct.currency != validCmd.Currency {
				return ledger.ErrCurrencyMismatch
			}
			d := deltas[id]
			if acct.postedDebits, err = ledger.CheckedAddInt64(acct.postedDebits, d[0]); err != nil {
				return err
			}
			if acct.postedCredits, err = ledger.CheckedAddInt64(acct.postedCredits, d[1]); err != nil {
				return err
			}
			bal, err := ledger.ComputeAccountBalance(
				validCmd.TenantID, acct.accountID, acct.currency, acct.normalSide, acct.enforceNonNeg,
				acct.postedDebits, acct.postedCredits, acct.pendingDebits, acct.pendingCredits,
			)
			if err != nil {
				return err
			}
			if acct.enforceNonNeg && bal.Available < 0 {
				return ledger.ErrInsufficientFunds
			}
		}
		for _, id := range sortedIDs {
			acct := accts[id]
			if _, err := conn.ExecContext(ctx,
				`UPDATE accounts SET posted_debits = ?, posted_credits = ? WHERE tenant_id = ? AND account_id = ?`,
				acct.postedDebits, acct.postedCredits, validCmd.TenantID, id,
			); err != nil {
				return err
			}
		}
		entryMeta := validCmd.MetadataJSON
		if validCmd.EffectiveAt != nil {
			entryMeta, err = ledger.EmbedEffectiveAtMetadata(validCmd.MetadataJSON, *validCmd.EffectiveAt)
			if err != nil {
				return err
			}
		}
		entry, err2 := appendJournalEntryCoreSQLite(
			ctx, conn, validCmd.TenantID, ledger.EntryTransfer, validCmd.IdempotencyKey,
			"", validCmd.Currency, validCmd.Legs, entryMeta,
		)
		if err2 != nil {
			return err2
		}
		if validCmd.EffectiveAt != nil {
			eff := *validCmd.EffectiveAt
			entry.EffectiveAt = &eff
			if _, err := conn.ExecContext(ctx,
				`INSERT INTO journal_entry_effective_dates (tenant_id, entry_seq, effective_ns) VALUES (?, ?, ?)`,
				validCmd.TenantID, int64(entry.Seq), eff.UnixNano(),
			); err != nil {
				return err
			}
		}
		respBytes, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES (?, ?, ?, ?, ?, ?)`,
			validCmd.TenantID, validCmd.IdempotencyKey, ledger.EntryTransfer, reqHash[:], string(respBytes), entry.CommittedAt.UnixNano(),
		); err != nil {
			return err
		}
		if err := appendOutboxEventSQLite(
			ctx, conn, validCmd.TenantID, ledger.EventTransferPosted, entry.EntryID,
			entry.Seq, entry.CommittedAt.UnixNano(), entry,
		); err != nil {
			return err
		}
		result = entry
		return nil
	})
	return result, err
}

func (s *Store) GetBalance(ctx context.Context, tenantID, accountID string) (ledger.AccountBalance, error) {
	tID, err := ledger.ValidateIdentifier(tenantID, "tenant_id")
	if err != nil {
		return ledger.AccountBalance{}, err
	}
	aID, err := ledger.ValidateIdentifier(accountID, "account_id")
	if err != nil {
		return ledger.AccountBalance{}, err
	}
	var currency string
	var normalSide ledger.NormalSide
	var nonNeg int
	var pDeb, pCred, pendDeb, pendCred int64
	err = s.db.QueryRowContext(ctx,
		`SELECT currency, normal_side, enforce_non_negative, posted_debits, posted_credits, pending_debits, pending_credits
		 FROM accounts WHERE tenant_id = ? AND account_id = ?`,
		tID, aID,
	).Scan(&currency, &normalSide, &nonNeg, &pDeb, &pCred, &pendDeb, &pendCred)
	if errors.Is(err, sql.ErrNoRows) {
		return ledger.AccountBalance{}, ledger.ErrAccountNotFound
	}
	if err != nil {
		return ledger.AccountBalance{}, err
	}
	return ledger.ComputeAccountBalance(tID, aID, currency, normalSide, nonNeg != 0, pDeb, pCred, pendDeb, pendCred)
}
