// Copyright (c) 2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package transfer

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/autobrr/qui/internal/fsops"
	"github.com/autobrr/qui/internal/sftptrace"
)

type ledger struct {
	mu      sync.Mutex
	live    int
	turn    int
	waiting int
	since   time.Time
	written int64
	pending []copied
	files   map[*groupFile]string
}

type unproven struct {
	pending []copied
	files   map[*groupFile]string
}

func (c *copier) startLedger(streams int) {
	c.ledger = ledger{live: streams, since: time.Now(), files: map[*groupFile]string{}}
}

func (c *copier) due(written int64) bool {
	cfg := c.j.svc.deps.Config
	l := &c.ledger
	l.written += written
	return cfg.CheckpointEvery > 0 && time.Since(l.since) >= cfg.CheckpointEvery ||
		cfg.FlushBytes > 0 && l.written >= cfg.FlushBytes
}

func (c *copier) asks(s *stream, written int64) bool {
	l := &c.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	if c.due(written) && l.waiting == 0 {
		l.turn++
		l.waiting = l.live
		l.written = 0
	}
	return l.waiting > 0 && s.handed < l.turn
}

func (c *copier) handIn(s *stream) (unproven, bool) {
	l := &c.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	l.add(s)
	s.handed = l.turn
	l.waiting--
	if l.waiting > 0 {
		return unproven{}, false
	}
	return l.take(), true
}

func (c *copier) leave(s *stream, ok bool) {
	l := &c.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	if ok {
		l.add(s)
	}
	l.live--
	if l.waiting > 0 && s.handed < l.turn {
		l.waiting--
	}
}

func (l *ledger) add(s *stream) {
	l.pending = append(l.pending, s.pending...)
	maps.Copy(l.files, s.dirty)
	s.pending = nil
	clear(s.dirty)
}

func (c *copier) rest() unproven {
	l := &c.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.take()
}

func (l *ledger) take() unproven {
	b := unproven{pending: l.pending, files: l.files}
	l.pending, l.files, l.since = nil, map[*groupFile]string{}, time.Now()
	return b
}

func (s *stream) turn(ctx context.Context, written int64) error {
	if !s.c.asks(s, written) {
		return nil
	}
	t0 := sftptrace.Now()
	if err := s.settle(); err != nil {
		return err
	}
	sftptrace.Span("s.settle", t0, s.id, 0, "")
	b, lead := s.c.handIn(s)
	if !lead {
		return nil
	}
	t0 = sftptrace.Now()
	if err := s.c.flush(ctx, b); err != nil {
		return err
	}
	sftptrace.Span("s.checkpoint", t0, s.id, int64(len(b.pending)), fmt.Sprintf("%d files", len(b.files)))
	return s.c.checkInstances(ctx, s.id)
}

func (c *copier) flush(ctx context.Context, b unproven) error {
	t0 := sftptrace.Now()
	defer func() { sftptrace.Span("c.flush", t0, 0, int64(len(b.files)), "") }()
	files := slices.SortedFunc(maps.Keys(b.files), func(x, y *groupFile) int { return strings.Compare(x.rel, y.rel) })
	confirmed := make([]bool, len(files))
	err := atOnce(len(files), func(i int) error {
		ok, err := c.sync(ctx, c.roots[i%len(c.roots)], files[i], b.files[files[i]])
		confirmed[i] = ok
		return err
	})
	if err != nil {
		return err
	}
	t1 := sftptrace.Now()
	defer func() { sftptrace.Span("c.prove", t1, 0, int64(len(b.pending)), "") }()
	return c.prove(ctx, b.pending, !slices.Contains(confirmed, false))
}

func (c *copier) sync(ctx context.Context, root fsops.Root, f *groupFile, name string) (bool, error) {
	t0 := sftptrace.Now()
	w, err := root.OpenWrite(ctx, name, 0)
	if err != nil {
		return false, temporary("qui cannot open %s on %s: %w", name, c.target, targetError{err})
	}
	defer func() { sftptrace.Span("c.sync", t0, 0, 0, traceChannel(w)) }()
	confirmed, err := w.Flush()
	if err != nil {
		_ = w.Close()
		return false, temporary("qui cannot flush %s on %s: %w", f.rel, c.target, targetError{err})
	}
	if err := w.Close(); err != nil {
		return false, temporary("qui cannot close %s on %s: %w", f.rel, c.target, targetError{err})
	}
	return confirmed, nil
}

func (s *stream) finish(f *groupFile) error {
	t0 := sftptrace.Now()
	defer func() { sftptrace.Span("s.finish", t0, s.id, 0, "") }()
	o := s.open[f]
	delete(s.open, f)
	if err := o.drain(); err != nil {
		_ = o.writer.Close()
		return temporary("qui cannot write on %s: %w", s.c.target, targetError{err})
	}
	if err := o.writer.Close(); err != nil {
		return temporary("qui cannot close %s on %s: %w", f.rel, s.c.target, targetError{err})
	}
	return nil
}

func (s *stream) settle() error {
	for f := range s.open {
		if err := s.finish(f); err != nil {
			return err
		}
	}
	return nil
}

func (s *stream) close() {
	for _, r := range s.reads {
		s.drop(r)
	}
	for _, o := range s.open {
		o.abort()
		_ = o.writer.Close()
	}
	clear(s.reads)
	clear(s.open)
}
