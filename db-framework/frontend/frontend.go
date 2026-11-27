// Package frontend separates wire protocols from query compilation and sessions.
package frontend

import (
	"context"
	"fmt"
	"net"
	"time"
)

type Statement interface {
	Parameters() int
	Columns() []string
}
type Compiler interface {
	Compile(string) (Statement, error)
}
type Result struct {
	Columns  []string
	Rows     [][]any
	Affected uint64
}
type State struct{ Autocommit, InTransaction bool }

// Session is connection-scoped and driven serially. Close follows the last
// Execute; a frontend must not call them concurrently.
type Session interface {
	UseDatabase(string) error
	Prepare(string) (Statement, error)
	Execute(context.Context, Statement, []any) (Result, error)
	State() State
	Close(context.Context) error
}
type SessionFactory func() Session
type Server interface {
	Address() string
	Close(context.Context) error
}
type Options struct {
	Listener       net.Listener
	User, Password string
	Sessions       SessionFactory
	CommandTimeout time.Duration
}
type Factory func(Options) (Server, error)

// Error carries protocol-neutral SQL diagnostics. A frontend maps these to its
// own wire representation; sessions do not import a protocol library.
type Error struct {
	Number            uint16
	SQLState, Message string
}

func (e *Error) Error() string { return e.Message }
func E(number uint16, state, format string, args ...any) error {
	return &Error{number, state, fmt.Sprintf(format, args...)}
}
