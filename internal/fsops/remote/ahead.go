// Copyright (c) 2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package remote

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"

	"github.com/autobrr/qui/internal/sftptrace"
)

func (a *ahead) TraceChannel() int64 { return a.f.ch }

const (
	aheadChunk  = 32 << 10
	aheadChunks = 64
)

type chunk struct {
	buf  []byte
	n    int
	err  error
	done chan struct{}
}

type ahead struct {
	f      *file
	size   int64
	chunks chan *chunk
	slots  chan struct{}
	stop   chan struct{}
	wg     sync.WaitGroup
	cur    *chunk
	at     int
}

func (b *Backend) OpenReadAhead(ctx context.Context, p string, offset, length, depth int64) (io.ReadCloser, error) {
	f, err := b.open(ctx, p, os.O_RDONLY, offset)
	if err != nil {
		return nil, err
	}
	size := max(1, min(depth, aheadChunk))
	n := int(min(max(1, depth/size), aheadChunks))
	a := &ahead{f: f, size: size, chunks: make(chan *chunk, n), slots: make(chan struct{}, n), stop: make(chan struct{})}
	a.wg.Go(func() { a.fetch(offset, offset+length) })
	return a, nil
}

func (a *ahead) fetch(from, to int64) {
	defer close(a.chunks)
	for off := from; off < to; {
		select {
		case a.slots <- struct{}{}:
		case <-a.stop:
			return
		}
		at := off
		c := &chunk{buf: make([]byte, min(a.size, to-at)), done: make(chan struct{})}
		a.chunks <- c
		a.wg.Go(func() { a.read(c, at) })
		off += int64(len(c.buf))
	}
}

func (a *ahead) read(c *chunk, off int64) {
	defer close(c.done)
	t0 := sftptrace.Now()
	c.n, c.err = a.f.f.ReadAt(c.buf, off)
	sftptrace.Span("r.readat", t0, a.f.ch, int64(c.n), "")
	switch {
	case c.n == len(c.buf):
		c.err = nil
	case errors.Is(c.err, io.EOF) && !lostConnection(c.err):
		c.err = io.EOF
	case c.err != nil:
		c.err = requestError("read", a.f.path, c.err)
	}
}

func (a *ahead) Read(p []byte) (int, error) {
	for a.cur == nil || a.at == a.cur.n {
		if a.cur != nil {
			if a.cur.err != nil {
				return 0, a.cur.err
			}
			<-a.slots
			a.cur = nil
		}
		t0 := sftptrace.Now()
		c, ok := <-a.chunks
		if !ok {
			return 0, io.EOF
		}
		<-c.done
		sftptrace.Span("r.aheadwait", t0, a.f.ch, int64(c.n), "")
		a.cur, a.at = c, 0
	}
	n := copy(p, a.cur.buf[a.at:a.cur.n])
	a.at += n
	return n, nil
}

func (a *ahead) Close() error {
	close(a.stop)
	a.wg.Wait()
	return a.f.Close()
}
