// Copyright (c) 2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package transfer

import (
	"cmp"
	"context"
	"io"

	"github.com/autobrr/qui/internal/fsops"
)

type pipe struct {
	w    *io.PipeWriter
	done chan error
}

type feed struct {
	r *io.PipeReader
	m *meter
}

func (f *feed) Read(p []byte) (int, error) {
	n, err := f.r.Read(p)
	f.m.add(int64(n))
	return n, err
}

func (f *feed) Len() int { return -1 }

func startPipe(w fsops.StreamWriter, m *meter) *pipe {
	r, pw := io.Pipe()
	p := &pipe{w: pw, done: make(chan error, 1)}
	go func() {
		_, err := w.WriteFrom(&feed{r: r, m: m})
		_ = r.CloseWithError(cmp.Or(err, io.ErrClosedPipe))
		p.done <- err
	}()
	return p
}

func (o *open) put(data []byte, m *meter) error {
	stream, ok := o.writer.(fsops.StreamWriter)
	if !ok {
		if _, err := o.writer.Write(data); err != nil {
			return err
		}
		m.add(int64(len(data)))
		return nil
	}
	if o.pipe == nil {
		o.pipe = startPipe(stream, m)
	}
	_, err := o.pipe.w.Write(data)
	return err
}

func (o *open) drain() error {
	if o.pipe == nil {
		return nil
	}
	p := o.pipe
	o.pipe = nil
	_ = p.w.Close()
	return <-p.done
}

func (o *open) abort() {
	if o.pipe == nil {
		return
	}
	p := o.pipe
	o.pipe = nil
	_ = p.w.CloseWithError(context.Canceled)
	<-p.done
}
