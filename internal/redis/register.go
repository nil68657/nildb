// Package redis implements NilDB's Redis data commands: strings, keys and
// expiry, hashes, lists, sets, sorted sets, GEO and the SCAN family. Every
// key has a metadata entry in the meta column family; strings keep their
// payload there, and hashes, lists, sets and sorted sets keep their
// elements in sub (and zscore) under a 64-bit version, as
// internal/layout and architecture.md section 3 describe.
package redis

import (
	"fmt"

	"github.com/nil68657/nildb/internal/command"
)

// groups holds one registration function per command group. Register
// calls them in order. A file that adds a group appends to groups from
// its own init function, for example
//
//	func init() { groups = append(groups, registerHash) }
//
// so adding a type never edits this file.
var groups = []func(*command.Registry){registerString, registerGeneric, registerExpire, registerScan}

// Option configures one Register call.
type Option func(*options)

// options is what the Options of one Register call set.
type options struct {
	keyHook keyHookFunc
}

// WithKeyHook makes every command this Register call adds call fn
// whenever it writes or deletes the metadata of key in db: from writeMeta
// and deleteKey (DEL, UNLINK, RENAME for both names, EXPIRE, PERSIST, SET
// over a key, ...) before the commit, and from FLUSHDB (key nil) and
// FLUSHALL (db 255) after Store.DeleteRanges returns. c is the running
// command, so fn can reach c.State. A command whose Ctx has no State
// calls no hook.
func WithKeyHook(fn func(c *command.Ctx, db uint8, key []byte)) Option {
	return func(o *options) { o.keyHook = fn }
}

// Register adds every Redis data command to r. command.Registry.Register
// panics on a name registered twice; Register turns that into an error.
// With WithKeyHook it wraps the handler of each command it adds, so the
// hook belongs to r and never to the package: two registries in one
// process keep separate hooks.
func Register(r *command.Registry, opts ...Option) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("redis: register: %v", p)
		}
	}()
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	first := len(r.Specs())
	for _, g := range groups {
		g(r)
	}
	if o.keyHook != nil {
		wrapKeyHook(r.Specs()[first:], o.keyHook)
	}
	return nil
}
