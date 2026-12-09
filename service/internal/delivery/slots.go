package delivery

import (
	"context"
	"sync"
)

// slots limits concurrent gateway calls. When none is free, waiters queue in
// two lanes and a released slot goes to the oldest high-Priority waiter
// first. This is the only place Priority has an effect: it decides which
// Device is served next, never the order within a Device (docs/adr/0002).
type slots struct {
	mu     sync.Mutex
	free   int
	high   []chan struct{}
	normal []chan struct{}
}

func newSlots(n int) *slots { return &slots{free: max(n, 1)} }

// acquire blocks until a slot is granted or ctx is done.
func (s *slots) acquire(ctx context.Context, high bool) error {
	s.mu.Lock()
	if s.free > 0 {
		s.free--
		s.mu.Unlock()
		return nil
	}
	grant := make(chan struct{})
	if high {
		s.high = append(s.high, grant)
	} else {
		s.normal = append(s.normal, grant)
	}
	s.mu.Unlock()

	select {
	case <-grant:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.remove(grant) { // granted while giving up: pass it on
			s.releaseLocked()
		}
		return ctx.Err()
	}
}

func (s *slots) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseLocked()
}

func (s *slots) releaseLocked() {
	for _, lane := range []*[]chan struct{}{&s.high, &s.normal} {
		if len(*lane) > 0 {
			grant := (*lane)[0]
			*lane = (*lane)[1:]
			close(grant)
			return
		}
	}
	s.free++
}

// remove drops a waiter that gave up; false if it was already granted.
func (s *slots) remove(grant chan struct{}) bool {
	for _, lane := range []*[]chan struct{}{&s.high, &s.normal} {
		for i, g := range *lane {
			if g == grant {
				*lane = append((*lane)[:i], (*lane)[i+1:]...)
				return true
			}
		}
	}
	return false
}
