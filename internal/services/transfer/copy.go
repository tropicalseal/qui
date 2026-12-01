// Copyright (c) 2025-2026, s0up and the autobrr contributors.
// SPDX-License-Identifier: GPL-2.0-or-later

package transfer

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha1" //nolint:gosec // BitTorrent v1 pieces are SHA-1
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/bits"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/autobrr/qui/internal/fsops"
	"github.com/autobrr/qui/internal/models"
	"github.com/autobrr/qui/internal/sftptrace"
)

func traceChannel(v any) string {
	if t, ok := v.(interface{ TraceChannel() int64 }); ok {
		return fmt.Sprint(t.TraceChannel())
	}
	return "local"
}

const incompleteExt = ".!qB"

const (
	minRange = 1 << 20
	maxFiles = 128
)

type open struct {
	writer fsops.FileWriter
	next   int64
}

type reading struct {
	name   string
	reader io.ReadCloser
	pos    int64
}

type copied struct {
	part  *part
	piece int
}

type task struct {
	p        *part
	from, to int
}

type copier struct {
	j              *job
	source, target string
	files          chan struct{}
	work           work

	mu     sync.Mutex
	checks sync.Mutex
}

type stream struct {
	id        int64
	c         *copier
	src       fsops.Backend
	dst       fsops.Root
	buf       []byte
	reads     map[string]*reading
	open      map[*groupFile]*open
	dirty     map[*groupFile]struct{}
	pending   []copied
	written   int64
	confirmed bool
}

type targetError struct{ error }

func (e targetError) Unwrap() error { return e.error }

func (j *job) copyAll(ctx context.Context) error {
	cfg := j.svc.deps.Config
	for drops := 0; ; {
		if err := j.checkPartials(ctx); err != nil {
			return err
		}
		before := j.flushedPieces
		err := j.copy(ctx)
		if err == nil || !errors.Is(err, fsops.ErrConnectionLost) {
			return err
		}
		if j.flushedPieces > before {
			drops = 0
		}
		if drops++; drops > cfg.Reconnects {
			return err
		}
		side := j.source.Name
		if _, ok := errors.AsType[targetError](err); ok {
			side = j.target.Name
		}
		j.logf("The connection to %s dropped. qui goes on with the pieces that are not proven yet.", side)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(cfg.ReconnectWait):
		}
	}
}

func provenCount(proven []byte) int {
	n := 0
	for _, b := range proven {
		n += bits.OnesCount8(b)
	}
	return n
}

func (j *job) copy(ctx context.Context) error {
	c := &copier{j: j, source: j.source.Name, target: j.target.Name, files: make(chan struct{}, maxFiles)}
	if j.made == nil {
		j.made = map[*groupFile]int64{}
	}
	t0 := sftptrace.Now()
	if err := j.linkCopies(ctx); err != nil {
		return err
	}
	sftptrace.Span("c.links", t0, 0, 0, "")
	runs, total, all := j.runs()
	j.meter.set(all-total, all)
	t0 = sftptrace.Now()
	conns, err := c.connections(ctx, total)
	if err != nil {
		return err
	}
	sftptrace.Span("c.connections", t0, 0, int64(len(conns)), "")
	tasks := split(runs, total, len(conns))
	t0 = sftptrace.Now()
	if err := c.create(ctx, tasks); err != nil {
		return err
	}
	sftptrace.Span("c.create", t0, 0, int64(len(tasks)), "")
	c.work.queue = tasks
	t0 = sftptrace.Now()
	g, streamCtx := errgroup.WithContext(ctx)
	for _, conn := range conns {
		s := &stream{id: sftptrace.ID(), c: c, src: conn.src, dst: conn.dst, reads: map[string]*reading{}, open: map[*groupFile]*open{}, dirty: map[*groupFile]struct{}{}, confirmed: true}
		g.Go(func() error { return s.run(streamCtx) })
	}
	if err := g.Wait(); err != nil {
		return err
	}
	sftptrace.Span("c.streams", t0, 0, total, "")
	t0 = sftptrace.Now()
	if err := c.check(ctx); err != nil {
		return err
	}
	sftptrace.Span("c.finalcheck", t0, 0, 0, "")
	t0 = sftptrace.Now()
	defer func() { sftptrace.Span("c.sizes", t0, 0, 0, "") }()
	return j.checkSourceSizes(ctx)
}

func (j *job) runs() (runs []task, total, all int64) {
	for _, p := range j.parts {
		info := p.src.info
		p.proven = make([]byte, (info.NumPieces()+7)/8)
		copy(p.proven, p.ProvenPieces)
		for piece := range info.NumPieces() {
			start := int64(piece) * info.PieceLength
			length := min(info.PieceLength, info.TotalLength()-start)
			if !slices.ContainsFunc(p.segments(start, length), func(s segment) bool { return j.writes(p, s) }) {
				continue
			}
			all += length
			if p.isProven(piece) || p.isChecked(piece) {
				continue
			}
			total += length
			if last := len(runs) - 1; last >= 0 && runs[last].p == p && runs[last].to == piece {
				runs[last].to++
			} else {
				runs = append(runs, task{p: p, from: piece, to: piece + 1})
			}
		}
	}
	return runs, total, all
}

func split(runs []task, total int64, n int) []task {
	size := (total + int64(n) - 1) / int64(n)
	var out []task
	for _, run := range runs {
		length := run.p.src.info.PieceLength
		pieces := max(1, int((size+length-1)/length))
		for from := run.from; from < run.to; from += pieces {
			out = append(out, task{p: run.p, from: from, to: min(from+pieces, run.to)})
		}
	}
	return out
}

type ends struct {
	src fsops.Backend
	dst fsops.Root
}

func (c *copier) connections(ctx context.Context, total int64) ([]ends, error) {
	want := int(min(max((total+minRange-1)/minRange, 1), models.MaxTransferStreams))
	srcs, err := c.sources(ctx, want)
	if err != nil {
		return nil, err
	}
	dsts, err := c.targets(ctx, want)
	if err != nil {
		return nil, err
	}
	out := make([]ends, max(len(srcs), len(dsts)))
	for i := range out {
		out[i] = ends{src: srcs[i%len(srcs)], dst: dsts[i%len(dsts)]}
	}
	return out, nil
}

func (c *copier) sources(ctx context.Context, want int) ([]fsops.Backend, error) {
	connector, ok := c.j.srcFiles.(fsops.Connector)
	if !ok || want == 1 {
		return []fsops.Backend{c.j.srcFiles}, nil
	}
	conns, err := connector.Connections(ctx, want)
	if err != nil {
		return nil, temporary("qui cannot read the files on %s: %w", c.source, err)
	}
	return conns, nil
}

func (c *copier) targets(ctx context.Context, want int) ([]fsops.Root, error) {
	connector, ok := c.j.dstFiles.(fsops.Connector)
	if !ok || want == 1 {
		return []fsops.Root{c.j.root}, nil
	}
	conns, err := connector.Connections(ctx, want)
	if err != nil {
		return nil, temporary("qui cannot write on %s: %w", c.target, targetError{err})
	}
	openers := make([]fsops.RootOpener, len(conns))
	for i, conn := range conns {
		opener, ok := conn.(fsops.RootOpener)
		if !ok {
			return []fsops.Root{c.j.root}, nil
		}
		openers[i] = opener
	}
	roots := make([]fsops.Root, len(openers))
	g, openCtx := errgroup.WithContext(ctx)
	for i, opener := range openers {
		g.Go(func() error {
			root, err := opener.OpenRoot(openCtx, c.j.rootDir)
			roots[i] = root
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, temporary("qui cannot open the save path %s on %s: %w", c.j.rootDir, c.target, targetError{err})
	}
	return roots, nil
}

func (c *copier) create(ctx context.Context, tasks []task) error {
	written := map[*groupFile]bool{}
	for _, t := range tasks {
		info := t.p.src.info
		start := int64(t.from) * info.PieceLength
		for _, s := range t.p.segments(start, min(int64(t.to)*info.PieceLength, info.TotalLength())-start) {
			if c.j.writes(t.p, s) {
				written[c.j.byRel[t.p.rel(t.p.plan[s.file])]] = true
			}
		}
	}
	var missing []*groupFile
	for _, f := range c.j.files {
		if _, made := c.j.made[f]; made || f.onTarget || f.size > 0 && !written[f] {
			continue
		}
		missing = append(missing, f)
	}
	return c.j.createTemps(ctx, missing)
}

type madeTemp struct {
	retaken, lost, created, flushed, confirmed bool
	err                                        error
}

func (j *job) createTemp(ctx context.Context, f *groupFile) error {
	return j.createTemps(ctx, []*groupFile{f})
}

func (j *job) createTemps(ctx context.Context, files []*groupFile) error {
	made := make([]madeTemp, len(files))
	_ = atOnce(len(files), func(i int) error {
		made[i] = j.makeTemp(ctx, files[i])
		return nil
	})
	errs := make([]error, len(files))
	for i, f := range files {
		m, name := made[i], j.tempName(f.rel)
		if m.retaken {
			delete(j.unanswered, name)
		}
		if m.lost {
			j.unanswered[name] = true
		}
		if m.created {
			j.made[f] = 0
		}
		errs[i] = m.err
		if m.flushed {
			errs[i] = cmp.Or(j.recordFlush(ctx, m.confirmed), m.err)
		}
	}
	return cmp.Or(errs...)
}

func (j *job) makeTemp(ctx context.Context, f *groupFile) madeTemp {
	var m madeTemp
	name := j.tempName(f.rel)
	if j.unanswered[name] {
		if err := j.root.Remove(ctx, name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			m.err = temporary("qui cannot remove %s on %s: %w", name, j.target.Name, targetError{err})
			return m
		}
		m.retaken = true
	}
	w, err := j.root.Create(ctx, name)
	if errors.Is(err, fsops.ErrConnectionLost) {
		m.lost, m.err = true, temporary("qui cannot create %s on %s: %w", name, j.target.Name, targetError{err})
		return m
	}
	if err != nil {
		m.err = permanent("qui cannot create %s on %s: %v", name, j.target.Name, err)
		return m
	}
	m.created = true
	if f.size == 0 {
		confirmed, err := w.Flush()
		if err != nil {
			_ = w.Close()
			m.err = temporary("qui cannot flush %s on %s: %w", f.rel, j.target.Name, targetError{err})
			return m
		}
		m.flushed, m.confirmed = true, confirmed
	}
	if err := w.Close(); err != nil {
		m.err = temporary("qui cannot close %s on %s: %w", f.rel, j.target.Name, targetError{err})
	}
	return m
}

func (j *job) retake(ctx context.Context, name string) error {
	if !j.unanswered[name] {
		return nil
	}
	if err := j.root.Remove(ctx, name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return temporary("qui cannot remove %s on %s: %w", name, j.target.Name, targetError{err})
	}
	delete(j.unanswered, name)
	return nil
}

func (c *copier) prove(ctx context.Context, pending []copied, confirmed bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	if err := c.j.recordFlush(ctx, confirmed); err != nil {
		return err
	}
	c.j.flushedPieces += len(pending)
	if c.j.rec.FlushState == FlushUnconfirmed {
		return nil
	}
	var parts []*part
	for _, done := range pending {
		done.part.proven[done.piece/8] |= 0x80 >> (done.piece % 8)
		if !slices.Contains(parts, done.part) {
			parts = append(parts, done.part)
		}
	}
	for _, p := range parts {
		p.ProvenPieces = p.proven
		if err := c.j.svc.deps.Store.SaveProven(ctx, c.j.rec.ID, p.position, p.proven); err != nil {
			return err
		}
	}
	return nil
}

func (c *copier) check(ctx context.Context) error {
	return c.checkFor(ctx, 0)
}

func (c *copier) checkFor(ctx context.Context, id int64) error {
	t0 := sftptrace.Now()
	c.checks.Lock()
	defer c.checks.Unlock()
	sftptrace.Span("s.checkwait", t0, id, 0, "")
	t0 = sftptrace.Now()
	defer func() { sftptrace.Span("s.check", t0, id, 0, "") }()
	t1 := sftptrace.Now()
	if err := c.j.checkInstances(ctx); err != nil {
		return err
	}
	sftptrace.Span("s.check.instances", t1, id, 0, "")
	t1 = sftptrace.Now()
	defer func() { sftptrace.Span("s.check.source", t1, id, 0, "") }()
	return c.j.checkSource(ctx)
}

func (s *stream) run(ctx context.Context) error {
	for {
		sp := s.c.take()
		if sp == nil {
			sftptrace.Span("s.idle", sftptrace.Now(), s.id, 0, "")
			return nil
		}
		sp.mu.Lock()
		from := sp.next
		sp.mu.Unlock()
		t0 := sftptrace.Now()
		err := s.task(ctx, sp)
		s.c.done(sp)
		sftptrace.Span("s.task", t0, s.id, 0, fmt.Sprintf("%d-%d", from, sp.to))
		t0 = sftptrace.Now()
		s.close()
		sftptrace.Span("s.close", t0, s.id, 0, "")
		if err != nil {
			return err
		}
	}
}

func (s *stream) task(ctx context.Context, sp *span) error {
	p := sp.p
	info := p.src.info
	window := s.c.window(p)
	for {
		from, to, ok := sp.claim(window)
		if !ok {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		start := int64(from) * info.PieceLength
		end := min(int64(to)*info.PieceLength, info.TotalLength())
		if int64(cap(s.buf)) < end-start {
			s.buf = make([]byte, end-start)
		}
		data := s.buf[:end-start]
		t0 := sftptrace.Now()
		if err := s.read(ctx, p, start, data); err != nil {
			return err
		}
		sftptrace.Span("s.read", t0, s.id, int64(len(data)), "")
		t0 = sftptrace.Now()
		for piece := from; piece < to; piece++ {
			at := int64(piece)*info.PieceLength - start
			if err := s.checkPiece(p, piece, data[at:min(at+info.PieceLength, end-start)]); err != nil {
				return err
			}
		}
		sftptrace.Span("s.hash", t0, s.id, int64(len(data)), "")
		t0 = sftptrace.Now()
		if err := s.writeWindow(ctx, p, from, to, data); err != nil {
			return err
		}
		sftptrace.Span("s.write", t0, s.id, int64(len(data)), "")
		if s.written >= s.c.j.svc.deps.Config.FlushBytes {
			if err := s.checkpoint(ctx); err != nil {
				return err
			}
		}
	}
	if len(s.pending) == 0 {
		return nil
	}
	return s.checkpoint(ctx)
}

func (s *stream) read(ctx context.Context, p *part, start int64, data []byte) error {
	segments := p.segments(start, int64(len(data)))
	paths := s.src.Paths()
	reads := make([]*reading, len(segments))
	errs := make([]error, len(segments))
	var wg sync.WaitGroup
	for i, seg := range segments {
		f := p.plan[seg.file]
		into := data[seg.at : seg.at+seg.n]
		if f.pad {
			clear(into)
			continue
		}
		name := paths.Join(p.src.torrent.SavePath, paths.FromSlash(f.name))
		r := s.reads[name]
		delete(s.reads, name)
		wg.Go(func() { reads[i], errs[i] = s.readFile(ctx, f, name, r, seg.offset, into) })
	}
	wg.Wait()
	for _, r := range reads {
		if r != nil {
			s.reads[r.name] = r
		}
	}
	return cmp.Or(errs...)
}

func (s *stream) readFile(ctx context.Context, f file, name string, r *reading, offset int64, into []byte) (*reading, error) {
	if r != nil && r.pos != offset {
		_ = r.reader.Close()
		r = nil
	}
	select {
	case s.c.files <- struct{}{}:
	case <-ctx.Done():
		if r != nil {
			_ = r.reader.Close()
		}
		return nil, ctx.Err()
	}
	defer func() { <-s.c.files }()
	if r == nil {
		t0 := sftptrace.Now()
		reader, err := s.src.OpenRead(ctx, name, offset)
		if err != nil {
			return nil, temporary("qui cannot read %s on %s: %w", f.name, s.c.source, err)
		}
		sftptrace.Span("s.openread", t0, s.id, 0, traceChannel(reader))
		r = &reading{name: name, reader: reader, pos: offset}
	}
	n, err := io.ReadFull(r.reader, into)
	r.pos += int64(n)
	if err != nil {
		_ = r.reader.Close()
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return nil, sourceChanged("the file " + f.name + " got shorter")
		}
		return nil, temporary("qui cannot read %s on %s: %w", f.name, s.c.source, err)
	}
	if r.pos == f.size {
		_ = r.reader.Close()
		return nil, nil
	}
	return r, nil
}

func (s *stream) checkPiece(p *part, piece int, data []byte) error {
	sum := sha1.Sum(data) //nolint:gosec // BitTorrent v1 pieces are SHA-1
	if !bytes.Equal(sum[:], p.src.info.Pieces[piece*sha1.Size:(piece+1)*sha1.Size]) {
		return permanent("Piece %d on %s does not match the .torrent. qBittorrent can find the damage with a recheck.", piece, s.c.source)
	}
	return nil
}

func (s *stream) writeWindow(ctx context.Context, p *part, from, to int, data []byte) error {
	for _, seg := range p.segments(int64(from)*p.src.info.PieceLength, int64(len(data))) {
		if !s.c.j.writes(p, seg) {
			s.c.j.meter.add(seg.n)
			continue
		}
		if err := s.write(ctx, p, seg, data[seg.at:seg.at+seg.n]); err != nil {
			return err
		}
	}
	for i := range to - from {
		s.pending = append(s.pending, copied{part: p, piece: from + i})
	}
	s.written += int64(len(data))
	return nil
}

type segment struct {
	file          int
	offset, at, n int64
}

func (p *part) segments(start, length int64) []segment {
	var out []segment
	end := start + length
	for i, f := range p.plan {
		from, to := max(start, f.offset), min(end, f.offset+f.size)
		if from < to {
			out = append(out, segment{file: i, offset: from - f.offset, at: from - start, n: to - from})
		}
	}
	return out
}

func (j *job) writes(p *part, s segment) bool {
	f := p.plan[s.file]
	if f.pad || f.onTarget {
		return false
	}
	g := j.byRel[p.rel(f)]
	return g.owner == p && !g.linked && !g.linksCopy
}

func (s *stream) write(ctx context.Context, p *part, seg segment, data []byte) error {
	f := s.c.j.byRel[p.rel(p.plan[seg.file])]
	o, err := s.writer(ctx, f, seg.offset)
	if err != nil {
		return err
	}
	if err := put(o.writer, data, s.c.j.meter); err != nil {
		return temporary("qui cannot write on %s: %w", s.c.target, targetError{err})
	}
	o.next += seg.n
	s.dirty[f] = struct{}{}
	if o.next == f.size {
		return s.finish(f)
	}
	return nil
}

func (s *stream) writer(ctx context.Context, f *groupFile, offset int64) (*open, error) {
	o := s.open[f]
	if o != nil && o.next != offset {
		if err := s.finish(f); err != nil {
			return nil, err
		}
		o = nil
	}
	if o == nil {
		t0 := sftptrace.Now()
		name := s.c.j.tempName(f.rel)
		w, err := s.dst.OpenWrite(ctx, name, offset)
		if errors.Is(err, fs.ErrNotExist) {
			w, err = s.dst.OpenWrite(ctx, name+incompleteExt, offset)
		}
		if err != nil {
			return nil, temporary("qui cannot open %s on %s: %w", name, s.c.target, targetError{err})
		}
		sftptrace.Span("s.openwrite", t0, s.id, 0, traceChannel(w))
		o = &open{writer: w, next: offset}
		s.open[f] = o
	}
	return o, nil
}

func (s *stream) finish(f *groupFile) error {
	t0 := sftptrace.Now()
	defer func() { sftptrace.Span("s.finish", t0, s.id, 0, "") }()
	o := s.open[f]
	delete(s.open, f)
	delete(s.dirty, f)
	confirmed, err := o.writer.Flush()
	if err != nil {
		_ = o.writer.Close()
		return temporary("qui cannot flush %s on %s: %w", f.rel, s.c.target, targetError{err})
	}
	s.confirmed = s.confirmed && confirmed
	if err := o.writer.Close(); err != nil {
		return temporary("qui cannot close %s on %s: %w", f.rel, s.c.target, targetError{err})
	}
	return nil
}

func (s *stream) checkpoint(ctx context.Context) error {
	t0 := sftptrace.Now()
	for f := range s.dirty {
		confirmed, err := s.open[f].writer.Flush()
		if err != nil {
			return temporary("qui cannot flush %s on %s: %w", f.rel, s.c.target, targetError{err})
		}
		s.confirmed = s.confirmed && confirmed
	}
	sftptrace.Span("s.flush", t0, s.id, int64(len(s.dirty)), "")
	clear(s.dirty)
	pending, confirmed := s.pending, s.confirmed
	s.pending, s.written, s.confirmed = nil, 0, true
	t0 = sftptrace.Now()
	if err := s.c.prove(ctx, pending, confirmed); err != nil {
		return err
	}
	sftptrace.Span("s.prove", t0, s.id, int64(len(pending)), "")
	return s.c.checkFor(ctx, s.id)
}

func (s *stream) close() {
	for _, r := range s.reads {
		_ = r.reader.Close()
	}
	for _, o := range s.open {
		_ = o.writer.Close()
	}
	clear(s.reads)
	clear(s.open)
	clear(s.dirty)
}

func (j *job) checkSourceSizes(ctx context.Context) error {
	paths := j.srcFiles.Paths()
	return atOnce(len(j.files), func(i int) error {
		f := j.files[i]
		info, err := j.srcFiles.Lstat(ctx, paths.Join(f.owner.src.torrent.SavePath, paths.FromSlash(f.name)))
		if err != nil {
			return temporary("qui cannot read %s on %s: %w", f.name, j.source.Name, err)
		}
		if info.Size != f.size {
			return sourceChanged("the file " + f.name + " changed its size")
		}
		return nil
	})
}

func (p *part) allProven() bool {
	for piece := range p.src.info.NumPieces() {
		if !p.isProven(piece) {
			return false
		}
	}
	return true
}

func (p *part) isProven(piece int) bool {
	return p.proven[piece/8]&(0x80>>(piece%8)) != 0
}

func put(w fsops.FileWriter, data []byte, m *meter) error {
	if stream, ok := w.(fsops.StreamWriter); ok {
		_, err := stream.WriteFrom(&metered{data: data, m: m})
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	m.add(int64(len(data)))
	return nil
}

type metered struct {
	data []byte
	m    *meter
}

func (r *metered) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	r.m.add(int64(n))
	return n, nil
}

func (r *metered) Len() int { return len(r.data) }
