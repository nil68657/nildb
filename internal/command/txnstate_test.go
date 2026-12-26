package command

import (
	"slices"
	"sync"
	"testing"
)

func TestTxnStateHooksRunOnceInOrder(t *testing.T) {
	s := NewTxnState()
	var got []int
	for i := range 3 {
		s.AfterCommit(func() { got = append(got, i) })
	}
	s.AfterCommit(nil) // ignored
	s.RunAfterCommit()
	if !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatalf("hooks ran as %v, want [0 1 2]", got)
	}
	s.RunAfterCommit()
	if len(got) != 3 {
		t.Fatalf("a second RunAfterCommit ran hooks again: %v", got)
	}
}

func TestTxnStateHookQueuedByHook(t *testing.T) {
	s := NewTxnState()
	var got []string
	s.AfterCommit(func() {
		got = append(got, "a")
		s.AfterCommit(func() { got = append(got, "c") })
	})
	s.AfterCommit(func() { got = append(got, "b") })
	s.RunAfterCommit()
	if !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("hooks ran as %v, want [a b c]", got)
	}
}

func TestTxnStatePanicStopsRun(t *testing.T) {
	s := NewTxnState()
	ran := 0
	s.AfterCommit(func() { ran++ })
	s.AfterCommit(func() { panic("boom") })
	s.AfterCommit(func() { ran += 10 })
	func() {
		defer func() {
			if p := recover(); p != "boom" {
				t.Errorf("recovered %v, want boom", p)
			}
		}()
		s.RunAfterCommit()
	}()
	if ran != 1 {
		t.Errorf("ran = %d, want 1: the hook after the panic must not run", ran)
	}
}

type keyA struct{}
type keyB struct{}

func TestTxnStateValues(t *testing.T) {
	s := NewTxnState()
	if v := s.Value(keyA{}); v != nil {
		t.Fatalf("Value of an unset key = %v", v)
	}
	s.SetValue(keyA{}, 1)
	s.SetValue(keyB{}, "b")
	s.SetValue(keyA{}, 2)
	if v := s.Value(keyA{}); v != 2 {
		t.Errorf("Value(keyA) = %v, want 2", v)
	}
	if v := s.Value(keyB{}); v != "b" {
		t.Errorf("Value(keyB) = %v, want b", v)
	}
	if v := s.Value("keyA"); v != nil {
		t.Errorf("a string key matched a struct key: %v", v)
	}
}

// TestTxnStateConcurrent is for -race.
func TestTxnStateConcurrent(t *testing.T) {
	s := NewTxnState()
	var mu sync.Mutex
	n := 0
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 100 {
				s.SetValue(i, j)
				_ = s.Value(i)
				s.AfterCommit(func() { mu.Lock(); n++; mu.Unlock() })
			}
		}()
	}
	wg.Wait()
	s.RunAfterCommit()
	if n != 800 {
		t.Errorf("%d hooks ran, want 800", n)
	}
	for i := range 8 {
		if v := s.Value(i); v != 99 {
			t.Errorf("Value(%d) = %v, want 99", i, v)
		}
	}
}
