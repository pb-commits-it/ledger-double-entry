package testpgsim

import (
	"fmt"
	"reflect"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type simRow struct {
	vals []any
	err  error
}

func (r *simRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.vals) {
		return fmt.Errorf("scan column count mismatch: dest=%d vals=%d", len(dest), len(r.vals))
	}
	for i := range dest {
		if err := assignValue(dest[i], r.vals[i]); err != nil {
			return err
		}
	}
	return nil
}

type simRows struct {
	rows [][]any
	idx  int
	err  error
}

func (r *simRows) Close()                                       { r.idx = len(r.rows) }
func (r *simRows) Err() error                                   { return r.err }
func (r *simRows) CommandTag() pgconn.CommandTag                { return pgconn.NewCommandTag("SELECT") }
func (r *simRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *simRows) RawValues() [][]byte                          { return nil }
func (r *simRows) Conn() *pgx.Conn                              { return nil }

func (r *simRows) Next() bool {
	if r.err != nil {
		return false
	}
	r.idx++
	return r.idx <= len(r.rows)
}

func (r *simRows) Values() ([]any, error) {
	if r.idx <= 0 || r.idx > len(r.rows) {
		return nil, fmt.Errorf("invalid row index")
	}
	return r.rows[r.idx-1], nil
}

func (r *simRows) Scan(dest ...any) error {
	vals, err := r.Values()
	if err != nil {
		return err
	}
	sr := simRow{vals: vals}
	return sr.Scan(dest...)
}

func assignValue(dest any, src any) error {
	switch d := dest.(type) {
	case *string:
		*d = src.(string)
	case *int64:
		*d = src.(int64)
	case *int:
		switch v := src.(type) {
		case int:
			*d = v
		case uint8:
			*d = int(v)
		case int64:
			*d = int(v)
		default:
			return fmt.Errorf("cannot scan %T into *int", src)
		}
	case *bool:
		*d = src.(bool)
	case *[]byte:
		b := src.([]byte)
		cp := make([]byte, len(b))
		copy(cp, b)
		*d = cp
	default:
		dv := reflect.ValueOf(dest)
		if dv.Kind() != reflect.Pointer || dv.IsNil() {
			return fmt.Errorf("unsupported scan dest %T", dest)
		}
		elem := dv.Elem()
		switch elem.Kind() {
		case reflect.Uint8:
			switch v := src.(type) {
			case uint8:
				elem.SetUint(uint64(v))
			case int:
				elem.SetUint(uint64(v))
			default:
				return fmt.Errorf("cannot scan %T into uint8 enum", src)
			}
		default:
			return fmt.Errorf("unsupported scan dest %T", dest)
		}
	}
	return nil
}

func pgUniqueViolation(constraint string) error {
	return &pgconn.PgError{
		Severity:       "ERROR",
		Code:           "23505",
		Message:        "duplicate key value violates unique constraint",
		ConstraintName: constraint,
	}
}

func pgSerializationFailure() error {
	return &pgconn.PgError{
		Severity: "ERROR",
		Code:     "40001",
		Message:  "could not serialize access due to concurrent update",
	}
}

func pgDeadlockDetected(msg string) error {
	return &pgconn.PgError{
		Severity: "ERROR",
		Code:     "40P01",
		Message:  msg,
	}
}

func pgImmutableViolation(msg string) error {
	return &pgconn.PgError{
		Severity: "ERROR",
		Code:     "23000",
		Message:  msg,
	}
}
