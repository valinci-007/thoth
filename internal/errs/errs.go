// Package errs defines the coded errors every layer returns to clients.
// The five-character codes follow the familiar SQLSTATE style.
package errs

import (
	"errors"
	"fmt"
)

// Codes used by Thoth.
const (
	Syntax               = "42601"
	UndefinedTable       = "42P01"
	UndefinedColumn      = "42703"
	UndefinedObject      = "42704"
	AmbiguousColumn      = "42702"
	DuplicateTable       = "42P07"
	DuplicateColumn      = "42701"
	Grouping             = "42803"
	DatatypeMismatch     = "42804"
	UndefinedFunction    = "42883"
	InsufficientRights   = "42501"
	NotSupported         = "0A000"
	UniqueViolation      = "23505"
	NotNullViolation     = "23502"
	StringTooLong        = "22001"
	NumericOutOfRange    = "22003"
	InvalidDatetime      = "22007"
	DivisionByZero       = "22012"
	InvalidCharacter     = "22021"
	InvalidText          = "22P02"
	SerializationFailure = "40001"
	Deadlock             = "40P01"
	ActiveTransaction    = "25001"
	NoActiveTransaction  = "25P01"
	FailedTransaction    = "25P02"
	OutOfMemory          = "53200"
	TooManyConnections   = "53300"
	ProgramLimit         = "54000"
	Shutdown             = "57P01"
	IOError              = "58030"
	ProtocolViolation    = "08P01"
	InvalidPassword      = "28P01"
	Corruption           = "XX001"
	Internal             = "XX000"
)

// Error is an error with a client-visible code.
type Error struct {
	Code string
	Msg  string
}

func (e *Error) Error() string { return e.Code + ": " + e.Msg }

// New builds a coded error.
func New(code, format string, args ...any) *Error {
	return &Error{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// CodeOf returns the code carried by err, or Internal when there is none.
func CodeOf(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return Internal
}

// MessageOf returns the message without the code prefix.
func MessageOf(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Msg
	}
	return err.Error()
}
