package service

import "slices"

// OnLiveSymbols registers fn to be called with the sorted set of live symbols
// that have bound rules: once after Load, and after every commit that changed
// the set. These are the symbols whose ticks have to come from the market, so
// the set is what the price stream must be subscribed to. Register before
// Load. fn is called on the engine goroutine and must not block; the slice is
// its own to keep.
func (e *Engine) OnLiveSymbols(fn func(symbols []string)) {
	e.onLive = fn
}

// publishLive hands the live symbols that have bound rules to the registered
// function if the set differs from the one it was given last. initial forces
// the call: after Load the function is told the set even when it is empty.
func (e *Engine) publishLive(initial bool) {
	if e.onLive == nil || (!initial && !e.liveStale) {
		return
	}
	e.liveStale = false
	live := []string{}
	for name, s := range e.symbols {
		if !s.persistent && len(s.bindings) > 0 {
			live = append(live, name)
		}
	}
	slices.Sort(live)
	// A group can take a symbol away and bring it back.
	if !initial && slices.Equal(live, e.live) {
		return
	}
	e.live = live
	e.onLive(slices.Clone(live))
}
