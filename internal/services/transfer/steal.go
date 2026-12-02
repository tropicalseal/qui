// Copyright (c) 2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package transfer

import (
	"fmt"
	"slices"
	"sync"

	"github.com/autobrr/qui/internal/sftptrace"
)

type span struct {
	p    *part
	mu   sync.Mutex
	next int
	to   int
}

func (sp *span) claim(window int) (from, to int, ok bool) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	if sp.next >= sp.to {
		return 0, 0, false
	}
	from = sp.next
	sp.next = min(from+window, sp.to)
	return from, sp.next, true
}

func (sp *span) until() int {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.to
}

type work struct {
	mu     sync.Mutex
	queue  []task
	active []*span
}

func (c *copier) window(p *part) int {
	return max(1, int(c.j.svc.deps.Config.ReadBytes/p.src.info.PieceLength))
}

func (c *copier) take() *span {
	c.work.mu.Lock()
	defer c.work.mu.Unlock()
	if len(c.work.queue) > 0 {
		t := c.work.queue[0]
		c.work.queue = c.work.queue[1:]
		return c.start(&span{p: t.p, next: t.from, to: t.to})
	}
	var largest *span
	var most int64
	for _, sp := range c.work.active {
		sp.mu.Lock()
		left := sp.to - sp.next
		if left >= 2*c.window(sp.p) && int64(left)*sp.p.src.info.PieceLength > most {
			largest, most = sp, int64(left)*sp.p.src.info.PieceLength
		}
		sp.mu.Unlock()
	}
	if largest == nil {
		return nil
	}
	largest.mu.Lock()
	defer largest.mu.Unlock()
	left := largest.to - largest.next
	if left < 2*c.window(largest.p) {
		return nil
	}
	half := &span{p: largest.p, next: largest.next + left/2, to: largest.to}
	sftptrace.Span("s.split", sftptrace.Now(), 0, int64(largest.to-half.next)*largest.p.src.info.PieceLength,
		fmt.Sprintf("%d-%d into %d-%d", largest.next, largest.to, half.next, largest.to))
	largest.to = half.next
	return c.start(half)
}

func (c *copier) start(sp *span) *span {
	c.work.active = append(c.work.active, sp)
	return sp
}

func (c *copier) done(sp *span) {
	c.work.mu.Lock()
	defer c.work.mu.Unlock()
	c.work.active = slices.DeleteFunc(c.work.active, func(other *span) bool { return other == sp })
}
