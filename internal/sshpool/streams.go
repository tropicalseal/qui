// Copyright (c) 2025-2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package sshpool

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/sftp"
	"github.com/rs/zerolog/log"
	"golang.org/x/crypto/ssh"

	"github.com/autobrr/qui/internal/models"
)

const (
	sshdMaxSessions = 10
	primaryChannels = sshdMaxSessions - execSessions - 1
)

type extra struct {
	client   *ssh.Client
	sftp     *sftp.Client
	calls    *sftpCalls
	own      bool
	lastUsed atomic.Int64
	handed   atomic.Bool
	retired  atomic.Bool
}

type limits struct {
	streams     int
	connections int
}

type host struct {
	client *ssh.Client
	calls  *sftpCalls
}

func (p *Pool) grow(ctx context.Context, inst *models.Instance, entry *entry, streams int) (int, error) {
	row, err := p.row(ctx, inst.ID)
	if err != nil {
		return 0, err
	}
	most := limits{streams: max(row.TransferStreams, 1) - 1, connections: max(row.SSHConnections, 1) - 1}
	want := min(streams-1, most.streams)

	select {
	case entry.growing <- struct{}{}:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	defer func() { <-entry.growing }()

	if err := entry.lock(ctx); err != nil {
		return 0, err
	}
	entry.retire(most)
	gen, primary := entry.gen, entry.client
	missing := want - len(entry.active())
	dials := max(0, min(missing, most.connections-entry.connections()))
	entry.unlock()
	if missing <= 0 || primary == nil {
		return want, nil
	}

	conns, connErrs := openEach(dials, func(_ int, x *extra) error {
		x.own = true
		x.calls = &sftpCalls{answered: x.touch}
		var err error
		x.client, x.sftp, err = p.open(ctx, row, x.calls)
		return err
	})
	if err := entry.lock(ctx); err != nil {
		closeAll(conns)
		return 0, err
	}
	hosts := entry.hosts(conns, missing-len(conns))
	entry.unlock()
	channels, channelErrs := openEach(len(hosts), func(i int, x *extra) error {
		x.client = hosts[i].client
		x.calls = &sftpCalls{answered: x.touch, host: hosts[i].calls}
		var err error
		x.sftp, err = p.attach(ctx, row, x.client, x.calls)
		return err
	})

	opened := slices.Concat(conns, channels)
	if err := entry.lock(ctx); err != nil {
		closeAll(opened)
		return 0, err
	}
	defer entry.unlock()
	if ctx.Err() != nil {
		closeAll(opened)
		return 0, ctx.Err()
	}
	if entry.gen != gen || p.isClosed() {
		closeAll(opened)
		return want, nil
	}
	entry.add(inst.ID, opened)
	if refusedOn(primary, hosts, channelErrs) {
		entry.shrinkPrimary(inst.ID, primary)
	}

	log.Debug().Int("instanceID", inst.ID).Int("wanted", missing).Int("connections", len(conns)).Int("channels", len(channels)).
		AnErr("refusal", errors.Join(append(connErrs, channelErrs...)...)).Msg("sshpool: opened extra streams")
	return want, nil
}

func openEach(n int, open func(int, *extra) error) ([]*extra, []error) {
	xs := make([]*extra, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			x := &extra{}
			if errs[i] = open(i, x); errs[i] == nil {
				xs[i] = x
			}
		})
	}
	wg.Wait()
	return slices.DeleteFunc(xs, func(x *extra) bool { return x == nil }), errs
}

func refusedOn(client *ssh.Client, hosts []host, errs []error) bool {
	for i, err := range errs {
		if _, refused := errors.AsType[*ssh.OpenChannelError](err); refused && hosts[i].client == client {
			return true
		}
	}
	return false
}

func closeAll(xs []*extra) {
	for _, x := range xs {
		x.close()
	}
}

func (x *extra) close() {
	if x.own {
		_ = x.client.Close()
		return
	}
	go func() { _ = x.sftp.Close() }()
}

func (x *extra) touch() { x.lastUsed.Store(time.Now().UnixNano()) }

func (x *extra) use() {
	x.handed.Store(true)
	x.touch()
	if h := x.calls.host; h != nil {
		h.answered()
	}
}

func (x *extra) retire() {
	x.retired.Store(true)
	if !x.own && !x.handed.Load() {
		x.close()
	}
}

func (x *extra) idleAfter() time.Duration {
	if x.retired.Load() {
		return retireIdle
	}
	return idleTimeout
}

func (e *entry) active() []*extra {
	load := map[*ssh.Client]int{e.client: 1}
	rank := make(map[*extra]int, len(e.extras))
	var out []*extra
	for _, x := range e.extras {
		if x.retired.Load() {
			continue
		}
		rank[x] = load[x.client]
		load[x.client]++
		out = append(out, x)
	}
	slices.SortStableFunc(out, func(a, b *extra) int { return rank[a] - rank[b] })
	return out
}

func (e *entry) connections() int {
	n := 0
	for _, x := range e.extras {
		if x.own && !x.retired.Load() {
			n++
		}
	}
	return n
}

func (e *entry) retire(most limits) {
	kept := 0
	gone := map[*ssh.Client]bool{}
	for _, x := range e.extras {
		switch {
		case !x.own:
		case x.retired.Load():
			gone[x.client] = true
		case kept == most.connections:
			x.retire()
			gone[x.client] = true
		default:
			kept++
		}
	}
	for _, x := range e.extras {
		if !x.own && gone[x.client] {
			x.retire()
		}
	}
	active := e.active()
	for _, x := range active[min(most.streams, len(active)):] {
		x.retire()
	}
}

func (e *entry) hosts(pending []*extra, n int) []host {
	var hosts []host
	load := map[*ssh.Client]int{e.client: 1}
	for _, x := range slices.Concat(e.extras, pending) {
		if x.own && !x.retired.Load() {
			hosts = append(hosts, host{client: x.client, calls: x.calls})
		}
		load[x.client]++
	}
	if e.client != nil {
		hosts = append(hosts, host{client: e.client, calls: e.calls})
	}
	out := make([]host, 0, max(n, 0))
	for range n {
		if load[e.client] > e.primaryRoom {
			hosts = slices.DeleteFunc(hosts, func(h host) bool { return h.client == e.client })
		}
		if len(hosts) == 0 {
			break
		}
		least := slices.MinFunc(hosts, func(a, b host) int { return load[a.client] - load[b.client] })
		load[least.client]++
		out = append(out, least)
	}
	return out
}

func (e *entry) shrinkPrimary(instanceID int, primary *ssh.Client) {
	if e.client != primary {
		return
	}
	open := 0
	var active []*extra
	for _, x := range e.extras {
		if !x.own && x.client == primary {
			open++
			if !x.retired.Load() {
				active = append(active, x)
			}
		}
	}
	sessions := 1 + open + len(e.slots) - int(e.parked.Load())
	e.primaryRoom = max(0, sessions-1-execSessions)
	for _, x := range active[min(e.primaryRoom, len(active)):] {
		x.retire()
	}
	log.Debug().Int("instanceID", instanceID).Int("sessions", sessions).Int("channels", e.primaryRoom).
		Msg("sshpool: the host allows fewer sessions, keeping room for commands")
}

func (e *entry) add(instanceID int, xs []*extra) {
	e.extras = append(e.extras, xs...)
	for _, x := range xs {
		done := make(chan struct{})
		go e.watchExtra(instanceID, x, done)
		go x.keepalive(instanceID, done, keepaliveInterval)
	}
}

func (e *entry) watchExtra(instanceID int, x *extra, done chan struct{}) {
	err := x.sftp.Wait()
	x.close()
	close(done)

	e.hold()
	defer e.unlock()
	e.extras = slices.DeleteFunc(e.extras, func(y *extra) bool { return y == x })
	if !x.own && x.client == e.client {
		e.unpark()
	}
	log.Debug().Int("instanceID", instanceID).Bool("connection", x.own).Err(err).Msg("sshpool: extra stream closed")
}

func (x *extra) keepalive(instanceID int, done <-chan struct{}, interval time.Duration) {
	idle := func() bool { return unused(x.calls, &x.lastUsed, x.idleAfter()) }
	if x.own {
		keepalive(instanceID, x.client, x.calls, done, interval, idle)
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
		}
		if idle() {
			log.Debug().Int("instanceID", instanceID).Msg("sshpool: closing idle channel")
			x.close()
			return
		}
	}
}
