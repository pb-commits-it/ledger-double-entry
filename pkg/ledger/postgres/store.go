package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

// Pool abstracts *pgxpool.Pool for PostgreSQL 14+ connection pooling.
type Pool interface {
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Close()
}

// Store implements ledger.Engine backed by PostgreSQL 14+ via pgx/v5.
type Store struct {
	pool       Pool
	isoLevel   pgx.TxIsoLevel
	maxRetries int
}

func Open(ctx context.Context, databaseURL string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	if cfg.MaxConns < 32 {
		cfg.MaxConns = 32
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	s := NewWithPool(pool)
	if err := s.Migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) NewWithPoolConfig(pool Pool) *Store { return NewWithPool(pool) }

func NewWithPool(pool Pool) *Store {
	return &Store{pool: pool, isoLevel: pgx.ReadCommitted, maxRetries: 32}
}

func (s *Store) Pool() Pool { return s.pool }
func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

func (s *Store) Migrate(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, schemaDDL); err != nil {
		return fmt.Errorf("apply postgres schema: %w", err)
	}
	if _, err := s.pool.Exec(ctx,
		`INSERT INTO tenant_schema_watermarks (tenant_id, effective_date_enforced_from_seq)
		 SELECT tenant_id, last_seq + 1 FROM tenant_heads
		 ON CONFLICT (tenant_id) DO NOTHING`,
	); err != nil {
		return fmt.Errorf("backfill postgres schema watermarks: %w", err)
	}
	zeroHash := make([]byte, 32)
	if _, err := s.pool.Exec(ctx,
		`INSERT INTO tenant_outbox_heads (tenant_id, last_event_seq, last_event_hash)
		 SELECT tenant_id, 0, $1 FROM tenant_heads
		 ON CONFLICT (tenant_id) DO NOTHING`,
		zeroHash,
	); err != nil {
		return fmt.Errorf("backfill postgres outbox heads: %w", err)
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

	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`INSERT INTO tenant_heads (tenant_id, last_seq, last_hash) VALUES ($1, 0, $2) ON CONFLICT (tenant_id) DO NOTHING`,
			validReq.TenantID, zeroHash,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO tenant_schema_watermarks (tenant_id, effective_date_enforced_from_seq)
			 SELECT tenant_id, last_seq + 1 FROM tenant_heads WHERE tenant_id = $1
			 ON CONFLICT (tenant_id) DO NOTHING`,
			validReq.TenantID,
		); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			`INSERT INTO accounts (tenant_id, account_id, name, currency, normal_side, enforce_non_negative, created_ns)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			validReq.TenantID, validReq.AccountID, validReq.Name, validReq.Currency,
			int(validReq.NormalSide), validReq.EnforceNonNegative, nowNs,
		)
		if _, dup := isUniqueViolationPG(err); dup {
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
		return appendOutboxEventPG(ctx, tx, validReq.TenantID, ledger.EventAccountCreated, validReq.AccountID, 0, nowNs, created)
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

	if existing, ok, err := checkIdempotentJournalPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	rawIDs := make([]string, 0, len(deltas))
	for id := range deltas {
		rawIDs = append(rawIDs, id)
	}
	sortedIDs := ledger.CanonicalUniqueAccountIDs(rawIDs)

	var result ledger.JournalEntry
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		if existing, ok, err := checkIdempotentJournalPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}
		accts, err := lockAccountsForUpdatePG(ctx, tx, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}
		if existing, ok, err := checkIdempotentJournalPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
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
			if _, err := tx.Exec(ctx,
				`UPDATE accounts SET posted_debits = $1, posted_credits = $2 WHERE tenant_id = $3 AND account_id = $4`,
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
		entry, err2 := appendJournalEntryCorePG(
			ctx, tx, validCmd.TenantID, ledger.EntryTransfer, validCmd.IdempotencyKey,
			"", validCmd.Currency, validCmd.Legs, entryMeta,
		)
		if err2 != nil {
			return err2
		}
		if validCmd.EffectiveAt != nil {
			eff := *validCmd.EffectiveAt
			entry.EffectiveAt = &eff
			if _, err := tx.Exec(ctx,
				`INSERT INTO journal_entry_effective_dates (tenant_id, entry_seq, effective_ns) VALUES ($1, $2, $3)`,
				validCmd.TenantID, int64(entry.Seq), eff.UnixNano(),
			); err != nil {
				return err
			}
		}
		respBytes, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			validCmd.TenantID, validCmd.IdempotencyKey, ledger.EntryTransfer, reqHash[:], string(respBytes), entry.CommittedAt.UnixNano(),
		); err != nil {
			return err
		}
		if err := appendOutboxEventPG(
			ctx, tx, validCmd.TenantID, ledger.EventTransferPosted, entry.EntryID,
			entry.Seq, entry.CommittedAt.UnixNano(), entry,
		); err != nil {
			return err
		}
		result = entry
		return nil
	})
	if cname, dup := isUniqueViolationPG(err); dup && isIdemConstraint(cname) {
		if existing, ok, rErr := checkIdempotentJournalPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); rErr != nil || ok {
			return existing, rErr
		}
	}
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
	var nonNeg bool
	var pDeb, pCred, pendDeb, pendCred int64
	err = s.pool.QueryRow(ctx,
		`SELECT currency, normal_side, enforce_non_negative, posted_debits, posted_credits, pending_debits, pending_credits
		 FROM accounts WHERE tenant_id = $1 AND account_id = $2`,
		tID, aID,
	).Scan(&currency, &normalSide, &nonNeg, &pDeb, &pCred, &pendDeb, &pendCred)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.AccountBalance{}, ledger.ErrAccountNotFound
	}
	if err != nil {
		return ledger.AccountBalance{}, err
	}
	return ledger.ComputeAccountBalance(tID, aID, currency, normalSide, nonNeg, pDeb, pCred, pendDeb, pendCred)
}
