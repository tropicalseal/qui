// Copyright (c) 2025-2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package sshpool

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"

	"github.com/autobrr/qui/internal/sftptrace"
)

var (
	traceMu    sync.Mutex
	traceConns = map[*ssh.Client]int64{}
	traceChans = map[*sftp.Client]int64{}
)

func TraceChannel(c *sftp.Client) int64 {
	traceMu.Lock()
	defer traceMu.Unlock()
	return traceChans[c]
}

func traceConn(c *ssh.Client) int64 {
	traceMu.Lock()
	defer traceMu.Unlock()
	id, ok := traceConns[c]
	if !ok {
		id = sftptrace.ID()
		traceConns[c] = id
	}
	return id
}

type traceFrames struct {
	conn, ch int64
	dir      string
	head     [9]byte
	got      int
	left     int64
}

func (f *traceFrames) scan(p []byte) {
	for len(p) > 0 {
		if f.got < len(f.head) {
			n := copy(f.head[f.got:], p)
			f.got += n
			p = p[n:]
			if f.got < len(f.head) {
				return
			}
			length := binary.BigEndian.Uint32(f.head[:4])
			sftptrace.Packet(f.conn, f.ch, f.dir, f.head[4], binary.BigEndian.Uint32(f.head[5:9]), length)
			f.left = int64(length) - 5
		}
		n := min(int64(len(p)), f.left)
		f.left -= n
		p = p[n:]
		if f.left <= 0 {
			f.got = 0
		}
	}
}

type sftpCalls struct {
	running    atomic.Int64
	lastAnswer atomic.Int64
	answered   func()
	host       *sftpCalls
}

func (c *sftpCalls) began(n int) {
	for ; c != nil; c = c.host {
		if c.running.Load() == 0 {
			c.lastAnswer.Store(time.Now().UnixNano())
		}
		c.running.Add(int64(n))
	}
}

func (c *sftpCalls) ended(n int) {
	for ; c != nil; c = c.host {
		c.lastAnswer.Store(time.Now().UnixNano())
		c.answered()
		c.running.Add(-int64(n))
	}
}

func (c *sftpCalls) stalled() bool {
	return c.running.Load() > 0 && time.Since(time.Unix(0, c.lastAnswer.Load())) > stallTimeout
}

func newSFTPClient(ctx context.Context, client *ssh.Client, calls *sftpCalls) (*sftp.Client, error) {
	session, err := client.NewSession()
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = session.Close() })
	conn, ch := traceConn(client), sftptrace.ID()
	sftpClient, err := startSFTP(session, calls, conn, ch)
	if err != nil {
		stop()
		_ = session.Close()
		return nil, err
	}
	if !stop() {
		go func() { _ = sftpClient.Close() }()
		return nil, ctx.Err()
	}
	traceMu.Lock()
	traceChans[sftpClient] = ch
	traceMu.Unlock()
	sftptrace.Channel(conn, ch, "sftp")
	return sftpClient, nil
}

func startSFTP(session *ssh.Session, calls *sftpCalls, conn, ch int64) (*sftp.Client, error) {
	stdin, err := session.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := session.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := session.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := session.RequestSubsystem("sftp"); err != nil {
		return nil, err
	}
	go func() { _, _ = io.Copy(io.Discard, stderr) }()
	return sftp.NewClientPipe(&answerReader{Reader: stdout, calls: calls, trace: traceFrames{conn: conn, ch: ch, dir: "ans"}}, &requestWriter{WriteCloser: sessionInput{stdin, session}, calls: calls, trace: traceFrames{conn: conn, ch: ch, dir: "req"}}, sftp.UseConcurrentWrites(true))
}

type sessionInput struct {
	io.WriteCloser
	session *ssh.Session
}

func (s sessionInput) Close() error {
	return errors.Join(s.WriteCloser.Close(), s.session.Close())
}

type requestWriter struct {
	io.WriteCloser
	calls  *sftpCalls
	frames packetFrames
	trace  traceFrames
}

func (w *requestWriter) Write(p []byte) (int, error) {
	if sftptrace.On() {
		w.trace.scan(p)
	}
	if began, _ := w.frames.scan(p); began > 0 {
		w.calls.began(began)
	}
	return w.WriteCloser.Write(p)
}

type answerReader struct {
	io.Reader
	calls  *sftpCalls
	frames packetFrames
	trace  traceFrames
}

func (r *answerReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if sftptrace.On() {
		r.trace.scan(p[:n])
	}
	if _, ended := r.frames.scan(p[:n]); ended > 0 {
		r.calls.ended(ended)
	}
	return n, err
}

type packetFrames struct {
	length [4]byte
	got    int
	left   int64
}

func (f *packetFrames) scan(p []byte) (began, ended int) {
	for len(p) > 0 {
		if f.got < len(f.length) {
			if f.got == 0 {
				began++
			}
			n := copy(f.length[f.got:], p)
			f.got += n
			p = p[n:]
			if f.got < len(f.length) {
				break
			}
			f.left = int64(binary.BigEndian.Uint32(f.length[:]))
		}
		n := min(int64(len(p)), f.left)
		f.left -= n
		p = p[n:]
		if f.left == 0 {
			ended++
			f.got = 0
		}
	}
	return began, ended
}
