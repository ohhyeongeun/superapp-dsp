package resilience

import (
	"sync"
	"sync/atomic"
)

type inflightCall struct {
	wg  sync.WaitGroup
	val any
	err error
}

// Singleflight coalesces concurrent hot-key reads into a single backend lookup.
type Singleflight struct {
	mu        sync.Mutex
	calls     map[string]*inflightCall
	coalesced atomic.Int64
}

func NewSingleflight() *Singleflight {
	return &Singleflight{
		calls: make(map[string]*inflightCall),
	}
}

func (sf *Singleflight) Do(key string, fn func() (any, error)) (any, error) {
	sf.mu.Lock()
	if c, ok := sf.calls[key]; ok {
		sf.coalesced.Add(1)
		sf.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err
	}
	c := &inflightCall{}
	c.wg.Add(1)
	sf.calls[key] = c
	sf.mu.Unlock()

	c.val, c.err = fn()
	c.wg.Done()

	sf.mu.Lock()
	delete(sf.calls, key)
	sf.mu.Unlock()

	return c.val, c.err
}

func (sf *Singleflight) CoalescedCount() int64 {
	return sf.coalesced.Load()
}
