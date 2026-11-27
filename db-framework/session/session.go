// Package session contains the execution contracts shared by session modules.
package session

import (
	"context"
	core "dbplan/framework/api"
	"dbplan/framework/frontend"
	"dbplan/framework/model"
)

type Reader interface {
	Get(context.Context, string, string) (core.Result, error)
}
type Store interface {
	Reader
	WriteDirect(context.Context, string, []model.Write) (core.Result, error)
}
type View interface {
	Reader
	// A nil error means a terminal committed decision. An uncertain result
	// must return an error; callers must not compensate a possible commit.
	Write(context.Context, string, []model.Write) (core.Record, error)
	Close(context.Context) error
}
type Transactions interface {
	Begin(context.Context, string) (View, error)
}
type Environment struct {
	Store        Store
	Transactions Transactions // nil rejects explicit and implicit transactions
	Compiler     frontend.Compiler
	Database     string
}
type Factory func(Environment) (frontend.SessionFactory, error)
