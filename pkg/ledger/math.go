package ledger

import "math"

// CheckedAddInt64 computes a + b and returns ErrAmountOverflow on signed 64-bit wraparound.
func CheckedAddInt64(a, b int64) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, ErrAmountOverflow
	}
	return a + b, nil
}

// CheckedSubInt64 computes a - b and returns ErrAmountOverflow on signed 64-bit wraparound.
func CheckedSubInt64(a, b int64) (int64, error) {
	if (b > 0 && a < math.MinInt64+b) || (b < 0 && a > math.MaxInt64+b) {
		return 0, ErrAmountOverflow
	}
	return a - b, nil
}

// ComputeAccountBalance derives normal posted, pending outflow, and available minor-unit balances
// without floating-point arithmetic. Pending inflows are never counted as available prior to capture.
func ComputeAccountBalance(
	tenantID, accountID, currency string,
	normalSide NormalSide,
	enforceNonNeg bool,
	postedDebits, postedCredits, pendingDebits, pendingCredits int64,
) (AccountBalance, error) {
	if !normalSide.Valid() {
		return AccountBalance{}, ErrInvalidInput
	}
	if postedDebits < 0 || postedCredits < 0 || pendingDebits < 0 || pendingCredits < 0 {
		return AccountBalance{}, ErrInvalidAmount
	}

	var postedNormal int64
	var pendingOutflow int64
	var err error
	if normalSide == DebitNormal {
		postedNormal, err = CheckedSubInt64(postedDebits, postedCredits)
		pendingOutflow = pendingCredits
	} else {
		postedNormal, err = CheckedSubInt64(postedCredits, postedDebits)
		pendingOutflow = pendingDebits
	}
	if err != nil {
		return AccountBalance{}, err
	}

	available, err := CheckedSubInt64(postedNormal, pendingOutflow)
	if err != nil {
		return AccountBalance{}, err
	}

	return AccountBalance{
		TenantID:           tenantID,
		AccountID:          accountID,
		Currency:           currency,
		NormalSide:         normalSide,
		EnforceNonNegative: enforceNonNeg,
		PostedDebits:       postedDebits,
		PostedCredits:      postedCredits,
		PendingDebits:      pendingDebits,
		PendingCredits:     pendingCredits,
		PostedNormal:       postedNormal,
		PendingOutflow:     pendingOutflow,
		Available:          available,
	}, nil
}
