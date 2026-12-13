package client_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/limidus/kdb/go/kdb/client"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/server"
)

// BenchmarkExecAutoCommit measures one SQL INSERT through Client.Exec with the server committing
// it in the statement's request (auto) against the client sending a TX_COMMIT after it (twostep,
// ConnectOptions.DisableSqlAutoCommit), on one connection at several numbers of concurrent
// callers.
//
// KDB_BENCH_STORE=file runs against a durable file store instead of memory. KDB_BENCH_DELAY (a
// duration, e.g. 250us) puts a proxy between client and server that holds every frame that long
// in each direction, standing in for a network: a round trip then costs twice that. Compare at a
// fixed count (-benchtime=20000x), since the store grows as the benchmark writes.
func BenchmarkExecAutoCommit(b *testing.B) {
	delay, _ := time.ParseDuration(os.Getenv("KDB_BENCH_DELAY"))
	for _, callers := range []int{1, 8, 64} {
		for _, mode := range []string{"twostep", "auto"} {
			b.Run(fmt.Sprintf("%s/callers=%d", mode, callers), func(b *testing.B) {
				var embedded *embed.EmbeddedKdbRuntime
				var err error
				if os.Getenv("KDB_BENCH_STORE") == "file" {
					embedded, err = embed.OpenFileRuntime(b.TempDir(), "demo", "app/data", schema.None())
				} else {
					embedded, err = embed.OpenMemoryRuntime("demo", "app/data", schema.None())
				}
				if err != nil {
					b.Fatal(err)
				}
				defer embedded.Close()
				rt := server.NewKdbServerRuntime(embedded)
				ln, err := server.ListenSqlWire("tcp://127.0.0.1:0?bind=true", rt)
				if err != nil {
					b.Fatal(err)
				}
				defer ln.Close()
				addr := ln.Addr().String()
				if delay > 0 {
					addr = delayProxy(b, addr, delay)
				}
				ctx := context.Background()
				c, err := client.ConnectWithOptions(ctx, "tcp://"+addr, "", client.ConnectOptions{DisableSqlAutoCommit: mode == "twostep"})
				if err != nil {
					b.Fatal(err)
				}
				defer c.Close()
				if _, err := c.Exec(ctx, "app/data", `CREATE TABLE items (name VARCHAR NOT NULL, n INT)`, nil); err != nil {
					b.Fatal(err)
				}
				payload := strings.Repeat("x", 200)
				var seq atomic.Int64
				var wg sync.WaitGroup
				b.ResetTimer()
				for i := 0; i < callers; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							n := seq.Add(1)
							if n > int64(b.N) {
								return
							}
							if _, err := c.Exec(ctx, "app/data", `INSERT INTO items (name, n) VALUES (?, ?)`, []any{payload, n}); err != nil {
								b.Error(err)
								return
							}
						}
					}()
				}
				wg.Wait()
			})
		}
	}
}

// delayProxy listens on a loopback port and relays to target, delivering every chunk delay after
// it was read, in order, in each direction - latency without a bandwidth limit, so pipelined
// frames stay pipelined.
func delayProxy(b *testing.B, target string, delay time.Duration) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { ln.Close() })
	relay := func(dst, src net.Conn) {
		type chunk struct {
			data []byte
			due  time.Time
		}
		queue := make(chan chunk, 4096)
		go func() {
			defer dst.Close()
			for ch := range queue {
				time.Sleep(time.Until(ch.due))
				if _, err := dst.Write(ch.data); err != nil {
					return
				}
			}
		}()
		defer close(queue)
		buf := make([]byte, 64<<10)
		for {
			n, err := src.Read(buf)
			if n > 0 {
				queue <- chunk{append([]byte(nil), buf[:n]...), time.Now().Add(delay)}
			}
			if err != nil {
				if err != io.EOF {
					_ = err
				}
				return
			}
		}
	}
	go func() {
		for {
			down, err := ln.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", target)
			if err != nil {
				down.Close()
				continue
			}
			go relay(up, down)
			go relay(down, up)
		}
	}()
	return ln.Addr().String()
}
