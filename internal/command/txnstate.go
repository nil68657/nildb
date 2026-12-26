package command

import "sync"

// TxnState is shared by every command of one transaction: one autocommit
// command, or every queued command of one EXEC. The server creates it and
// puts it in Ctx.State. Handlers queue work on it that must wait for the
// commit (a cache may gain an entry only once the batch that justifies it
// is durable), and the commands of one EXEC pass values to each other
// through it. It is safe for concurrent use.
type TxnState struct {
	mu    sync.Mutex
	hooks []func()
	vals  []stateValue
}

// stateValue is one SetValue entry. A transaction holds few values, and a
// slice of them costs no map allocation per command.
type stateValue struct{ key, v any }

// NewTxnState returns a state with no hooks and no values.
func NewTxnState() *TxnState { return &TxnState{} }

// AfterCommit queues fn to run once the command has finished without
// failing, while its locks are still held: after a successful commit, or
// when the command wrote nothing through Ctx.Txn (FLUSHDB and FLUSHALL,
// which commit through Store.DeleteRanges, and every read). It does not
// run after a commit error, a handler panic or a discarded EXEC. Inside
// EXEC the hooks of every queued command run after the single commit, in
// the order they were queued.
func (s *TxnState) AfterCommit(fn func()) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.hooks = append(s.hooks, fn)
	s.mu.Unlock()
}

// Value returns what SetValue stored under key, or nil. Keys follow the
// context.Context convention: an unexported type of the package that owns
// the value, so two packages never collide.
func (s *TxnState) Value(key any) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.vals {
		if s.vals[i].key == key {
			return s.vals[i].v
		}
	}
	return nil
}

// SetValue stores v under key, replacing an earlier value. key must be
// comparable.
func (s *TxnState) SetValue(key, v any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.vals {
		if s.vals[i].key == key {
			s.vals[i].v = v
			return
		}
	}
	s.vals = append(s.vals, stateValue{key: key, v: v})
}

// RunAfterCommit runs the queued hooks in order, each once, and empties
// the queue; the server calls it. A hook may queue another, which runs
// before RunAfterCommit returns. A hook that panics stops the run: the
// panic reaches the server, which replies with an internal error, and the
// hooks queued after it never run.
func (s *TxnState) RunAfterCommit() {
	for {
		s.mu.Lock()
		if len(s.hooks) == 0 {
			s.hooks = nil
			s.mu.Unlock()
			return
		}
		fn := s.hooks[0]
		s.hooks[0] = nil
		s.hooks = s.hooks[1:]
		s.mu.Unlock()
		fn()
	}
}
