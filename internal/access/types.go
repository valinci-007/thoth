// Package access holds the access methods: the value types and their
// encodings, heap files, B+tree indexes and vacuum.
package access

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"thoth/internal/errs"
)

// Type is a column type. The numbers are the Sphinx type ids.
type Type uint8

// Column types. TypeNull is the type of a bare NULL literal.
const (
	TypeNull      Type = 0
	TypeInt       Type = 1
	TypeDouble    Type = 2
	TypeBool      Type = 3
	TypeVarchar   Type = 4
	TypeTimestamp Type = 5
)

func (t Type) String() string {
	switch t {
	case TypeInt:
		return "INT"
	case TypeDouble:
		return "DOUBLE"
	case TypeBool:
		return "BOOLEAN"
	case TypeVarchar:
		return "VARCHAR"
	case TypeTimestamp:
		return "TIMESTAMP"
	}
	return "NULL"
}

// MaxVarchar is the largest n in VARCHAR(n), in bytes.
const MaxVarchar = 4000

// Column describes one table column.
type Column struct {
	Name       string
	Type       Type
	Len        int // VARCHAR(n) limit in bytes
	Nullable   bool
	PrimaryKey bool
}

// Value is one SQL value. INT, BOOLEAN (0/1) and TIMESTAMP (microseconds since
// 2000-01-01 UTC) use I, DOUBLE uses F, VARCHAR uses S.
type Value struct {
	Type Type
	Null bool
	I    int64
	F    float64
	S    string
}

// Constructors.
func Null(t Type) Value        { return Value{Type: t, Null: true} }
func Int(i int64) Value        { return Value{Type: TypeInt, I: i} }
func Double(f float64) Value   { return Value{Type: TypeDouble, F: f} }
func Varchar(s string) Value   { return Value{Type: TypeVarchar, S: s} }
func Timestamp(us int64) Value { return Value{Type: TypeTimestamp, I: us} }
func Bool(b bool) Value {
	if b {
		return Value{Type: TypeBool, I: 1}
	}
	return Value{Type: TypeBool}
}

// IsTrue reports whether v is BOOLEAN true (NULL is not true).
func (v Value) IsTrue() bool { return !v.Null && v.I != 0 }

// Compare orders two non-NULL values of the same type: -1, 0 or 1. NaN equals
// itself and sorts above every other DOUBLE, matching the index key order.
func Compare(a, b Value) int {
	switch a.Type {
	case TypeDouble:
		switch {
		case a.F < b.F:
			return -1
		case a.F > b.F:
			return 1
		case a.F == b.F:
			return 0
		}
		an, bn := math.IsNaN(a.F), math.IsNaN(b.F)
		switch {
		case an && bn:
			return 0
		case an:
			return 1
		}
		return -1
	case TypeVarchar:
		return strings.Compare(a.S, b.S)
	}
	switch {
	case a.I < b.I:
		return -1
	case a.I > b.I:
		return 1
	}
	return 0
}

// CompareNullsFirst is Compare extended to NULLs, which sort first.
func CompareNullsFirst(a, b Value) int {
	switch {
	case a.Null && b.Null:
		return 0
	case a.Null:
		return -1
	case b.Null:
		return 1
	}
	return Compare(a, b)
}

const epochUnix = 946684800

// TimestampFromTime converts a time to microseconds since 2000-01-01 UTC.
func TimestampFromTime(t time.Time) int64 {
	return (t.Unix()-epochUnix)*1_000_000 + int64(t.Nanosecond())/1000
}

// TimeFromTimestamp is the inverse of TimestampFromTime.
func TimeFromTimestamp(us int64) time.Time {
	sec := us / 1_000_000
	rem := us % 1_000_000
	if rem < 0 {
		sec--
		rem += 1_000_000
	}
	return time.Unix(sec+epochUnix, rem*1000).UTC()
}

var timestampLayouts = []string{
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04",
	"2006-01-02",
}

// ParseTimestamp reads a timestamp literal; without a zone it is UTC.
func ParseTimestamp(s string) (Value, error) {
	s = strings.TrimSpace(s)
	for _, l := range timestampLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return Timestamp(TimestampFromTime(t)), nil
		}
	}
	return Value{}, errs.New(errs.InvalidDatetime, "invalid timestamp %q (expected YYYY-MM-DD HH:MM:SS)", s)
}

// Text renders a non-NULL value the way Sphinx sends it.
func (v Value) Text() string {
	switch v.Type {
	case TypeInt:
		return strconv.FormatInt(v.I, 10)
	case TypeDouble:
		a := math.Abs(v.F)
		if a != 0 && (a < 1e-4 || a >= 1e15) && !math.IsInf(v.F, 0) {
			return strconv.FormatFloat(v.F, 'e', -1, 64)
		}
		return strconv.FormatFloat(v.F, 'f', -1, 64)
	case TypeBool:
		if v.I != 0 {
			return "true"
		}
		return "false"
	case TypeVarchar:
		return v.S
	case TypeTimestamp:
		return TimeFromTimestamp(v.I).Format("2006-01-02 15:04:05.999999")
	}
	return ""
}

// String renders the value for EXPLAIN and debugging.
func (v Value) String() string {
	if v.Null {
		return "NULL"
	}
	switch v.Type {
	case TypeVarchar:
		return "'" + strings.ReplaceAll(v.S, "'", "''") + "'"
	case TypeTimestamp:
		return "TIMESTAMP '" + v.Text() + "'"
	}
	return v.Text()
}

// CheckColumn verifies that v can be stored in c: type, NULL, length.
func CheckColumn(c *Column, v Value) error {
	if v.Null {
		if !c.Nullable {
			return errs.New(errs.NotNullViolation, "column %q cannot be NULL", c.Name)
		}
		return nil
	}
	if v.Type != c.Type {
		return errs.New(errs.DatatypeMismatch, "column %q is %s but the value is %s", c.Name, c.Type, v.Type)
	}
	if c.Type == TypeVarchar {
		if len(v.S) > c.Len {
			return errs.New(errs.StringTooLong, "value too long for column %q VARCHAR(%d): %d bytes", c.Name, c.Len, len(v.S))
		}
		if strings.IndexByte(v.S, 0) >= 0 {
			return errs.New(errs.InvalidCharacter, "column %q: a string cannot contain a zero byte", c.Name)
		}
	}
	return nil
}

// TypeText renders a column type as written in CREATE TABLE.
func (c Column) TypeText() string {
	if c.Type == TypeVarchar {
		return fmt.Sprintf("VARCHAR(%d)", c.Len)
	}
	return c.Type.String()
}
