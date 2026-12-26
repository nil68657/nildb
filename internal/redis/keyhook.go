package redis

import (
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
)

// keyHookFunc is the hook WithKeyHook installs.
type keyHookFunc func(c *command.Ctx, db uint8, key []byte)

// keyHookSlot is the command.TxnState key under which a wrapped handler
// leaves its registry's hook for writeMeta, deleteKey and the flushes.
type keyHookSlot struct{}

// allDBs is the db FLUSHALL passes to the key hook.
const allDBs uint8 = 255

// wrapKeyHook replaces the handler of each spec, and of each subcommand
// of a container, with one that stores fn in c.State before it runs. The
// specs are already registered; Register calls it before the server
// serves, which is when a registry may still change.
func wrapKeyHook(specs []*command.Spec, fn keyHookFunc) {
	for _, s := range specs {
		if s.Run != nil {
			s.Run = withKeyHook(s.Run, fn)
		}
		for _, sub := range s.Subs() {
			if sub.Run != nil {
				sub.Run = withKeyHook(sub.Run, fn)
			}
		}
	}
}

func withKeyHook(run command.Handler, fn keyHookFunc) command.Handler {
	return func(c *command.Ctx, args [][]byte) resp.Reply {
		if c.State != nil {
			c.State.SetValue(keyHookSlot{}, fn)
		}
		return run(c, args)
	}
}

// keyHook calls the running command's key hook, if its registry has one,
// for a metadata write or delete of key in db. key is nil for FLUSHDB and
// db is allDBs for FLUSHALL.
func keyHook(c *command.Ctx, db uint8, key []byte) {
	if c.State == nil {
		return
	}
	if fn, ok := c.State.Value(keyHookSlot{}).(keyHookFunc); ok {
		fn(c, db, key)
	}
}
