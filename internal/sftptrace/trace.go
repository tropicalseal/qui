package sftptrace

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

var (
	once  sync.Once
	mu    sync.Mutex
	out   *bufio.Writer
	on    bool
	ids   atomic.Int64
	epoch = time.Now()
)

func setup() {
	dir := os.Getenv("QUI_SFTP_TRACE")
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	f, err := os.Create(filepath.Join(dir, fmt.Sprintf("trace-%s.csv", time.Now().Format("20060102-150405"))))
	if err != nil {
		return
	}
	out = bufio.NewWriterSize(f, 1<<20)
	fmt.Fprintf(out, "kind,t0_ns,t1_ns,a,b,c,d,e\n")
	fmt.Fprintf(out, "epoch,%d,0,,,,,\n", epoch.UnixNano())
	on = true
	go func() {
		for range time.Tick(time.Second) {
			mu.Lock()
			_ = out.Flush()
			mu.Unlock()
		}
	}()
}

func On() bool {
	once.Do(setup)
	return on
}

func ID() int64 { return ids.Add(1) }

func Now() int64 { return int64(time.Since(epoch)) }

func Packet(conn, ch int64, dir string, typ byte, id uint32, length uint32) {
	if !On() {
		return
	}
	t := Now()
	mu.Lock()
	fmt.Fprintf(out, "pkt,%d,0,%d,%d,%s,%d,%d,%d\n", t, conn, ch, dir, typ, id, length)
	mu.Unlock()
}

func Span(kind string, t0 int64, stream int64, bytes int64, note string) {
	if !On() {
		return
	}
	t1 := Now()
	mu.Lock()
	fmt.Fprintf(out, "span,%d,%d,%d,%s,%d,%q,\n", t0, t1, stream, kind, bytes, note)
	mu.Unlock()
}

func Channel(conn, ch int64, role string) {
	if !On() {
		return
	}
	t := Now()
	mu.Lock()
	fmt.Fprintf(out, "chan,%d,0,%d,%d,%s,,\n", t, conn, ch, role)
	mu.Unlock()
}
