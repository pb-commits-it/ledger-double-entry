package ledger

import "errors"

var (
	// ErrNotImplemented indicates an unimplemented store capability.
	ErrNotImplemented = errors.New("ledger: not implemented")
	// ErrInvalidInput indicates malformed tenant, account, currency, or metadata fields.
	ErrInvalidInput = errors.New("ledger: invalid input")
	// ErrInvalidAmount indicates a non-positive or non-integer minor-unit amount.
	ErrInvalidAmount = errors.New("ledger: amount_minor must be strictly greater than zero")
	// ErrAmountOverflow indicates signed 64-bit integer overflow during balance or leg arithmetic.
	ErrAmountOverflow = errors.New("ledger: int64 minor-unit overflow")
	// ErrUnbalancedEntry indicates sum(debits) != sum(credits) or fewer than two legs.
	ErrUnbalancedEntry = errors.New("ledger: journal entry must have >= 2 legs with sum(debits) == sum(credits)")
	// ErrCurrencyMismatch indicates an account currency does not match the command currency.
	ErrCurrencyMismatch = errors.New("ledger: account currency mismatch")
	// ErrAccountExists indicates the (tenant_id, account_id) pair already exists.
	ErrAccountExists = errors.New("ledger: account already exists")
	// ErrAccountNotFound indicates a referenced (tenant_id, account_id) does not exist.
	ErrAccountNotFound = errors.New("ledger: account not found")
	// ErrInsufficientFunds indicates an operation would drive available balance below zero on a guarded account.
	ErrInsufficientFunds = errors.New("ledger: insufficient available funds")
	// ErrIdempotencyConflict indicates an Idempotency-Key was replayed with a mutated request payload.
	ErrIdempotencyConflict = errors.New("ledger: idempotency key replayed with mismatched payload")
	// ErrHoldExists indicates a hold_id already exists under a different Idempotency-Key.
	ErrHoldExists = errors.New("ledger: hold already exists")
	// ErrHoldNotFound indicates the target hold_id does not exist for the tenant.
	ErrHoldNotFound = errors.New("ledger: hold not found")
	// ErrHoldNotActive indicates a hold was already captured, voided, or expired.
	ErrHoldNotActive = errors.New("ledger: hold is no longer active")
	// ErrHoldExpired indicates an active hold has passed its expires_at timestamp and cannot be captured.
	ErrHoldExpired = errors.New("ledger: hold has expired")
	// ErrCaptureExceedsHold indicates capture amount_minor exceeds the authorized hold amount_minor.
	ErrCaptureExceedsHold = errors.New("ledger: capture amount exceeds held amount")
	// ErrImmutableLedger indicates an attempted UPDATE or DELETE on append-only journal tables.
	ErrImmutableLedger = errors.New("ledger: append-only ledger table cannot be modified")
	// ErrIntegrityViolation indicates cryptographic hash-chain or conservation verification failed.
	ErrIntegrityViolation = errors.New("ledger: integrity verification failed")
	// ErrScheduleExists indicates a schedule_id already exists under a different Idempotency-Key.
	ErrScheduleExists = errors.New("ledger: scheduled entry already exists")
	// ErrScheduleNotFound indicates the target schedule_id does not exist for the tenant.
	ErrScheduleNotFound = errors.New("ledger: scheduled entry not found")
	// ErrScheduleNotPending indicates a scheduled entry was already posted, failed, or canceled.
	ErrScheduleNotPending = errors.New("ledger: scheduled entry is no longer pending")
	// ErrSequenceOutOfRange indicates a requested journal sequence number does not exist for the tenant.
	ErrSequenceOutOfRange = errors.New("ledger: journal sequence number out of range")
	// ErrOutboxSeqOutOfRange indicates an outbox acknowledgement sequence exceeds the tenant outbox head.
	ErrOutboxSeqOutOfRange = errors.New("ledger: outbox acknowledgement sequence exceeds head_event_seq")
)
