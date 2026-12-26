// nildb is the NilDB server: Redis 7.2 data commands, ROCKS.* admin
// commands, the DOC.* document and NIL.* analytics commands, and the
// RedisTimeSeries TS.* commands with NIL.TSADMIN, over RESP2 and RESP3 on
// one port, stored in RocksDB or, in a binary built with -tags nilengine
// (make build-engines), in one of NilDB's Rust engines chosen with
// --engine. nildb -h lists the flags; --config names a key=value file
// (internal/config).
//
// SIGINT, SIGTERM or the SHUTDOWN command stop it: the listener closes,
// in-flight commands finish (sockets still busy after 5 s are closed),
// the query engine and the time-series store stop, the WAL is fsynced
// and the store is closed.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nil68657/nildb/internal/admin"
	"github.com/nil68657/nildb/internal/analytics"
	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/cmddoc"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/docstore"
	"github.com/nil68657/nildb/internal/query"
	"github.com/nil68657/nildb/internal/redis"
	"github.com/nil68657/nildb/internal/server"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscmd"
	"github.com/nil68657/nildb/internal/tsstore"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("nildb: ")
	if err := run(os.Args[1:]); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

// run serves until SIGINT, SIGTERM or SHUTDOWN. Cleanup runs in deferred
// calls, last registered first, once Serve has returned: the WAL ticker
// stops, the query engine closes its cursors, the time-series store stops
// its sealer, retention job and sweeper, then the final WAL fsync and the
// store close. With --enable-debug-commands, config.Parse installs a
// config.OffsetClock that the store and the server share, so NIL.DEBUG
// CLOCK-ADVANCE moves both.
func run(args []string) (err error) {
	cfg, err := config.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		config.Usage(os.Stdout)
		return nil
	}
	if err != nil {
		return err
	}

	st, err := openStore(&cfg)
	if err != nil {
		return err
	}
	defer func() {
		if !st.ReadOnly() {
			if serr := st.FlushWAL(true); serr != nil {
				log.Printf("final WAL sync: %v", serr)
			}
		}
		if cerr := st.Close(); cerr != nil && err == nil {
			err = fmt.Errorf("close store: %w", cerr)
		}
	}()

	cat, err := catalog.Open(st)
	if err != nil {
		return fmt.Errorf("open catalog: %w", err)
	}
	ds := docstore.New(st, cat)
	if !st.ReadOnly() {
		if err := ds.ResumeBuilds(); err != nil {
			return fmt.Errorf("resume index builds: %w", err)
		}
	}

	// The time-series store loads every time-series collection and runs
	// crash recovery here, before any command can reach it. Recovery seals
	// the windows a crash left behind and rebuilds the tails of the open
	// ones; on --readonly it writes nothing and starts no goroutine. The
	// deferred Close runs after the query engine's and before the store's.
	ts, err := tsstore.Open(st, cat, &cfg)
	if err != nil {
		return fmt.Errorf("open time-series store: %w", err)
	}
	defer ts.Close()

	reg := command.NewRegistry()
	reg.SetCatalog(catalogView{cat})
	srv := server.New(&cfg, st, reg)
	// The key hook keeps tsstore's key cache in step with DEL, RENAME,
	// EXPIRE, FLUSHDB and every other write of Redis key metadata.
	if err := redis.Register(reg, redis.WithKeyHook(tscmd.KeyHook(ts))); err != nil {
		return err
	}
	if err := admin.Register(reg, srv, st); err != nil {
		return err
	}

	// DOC.* and NIL.* share one query engine, which reads time-series
	// collections through ts. Its deferred Close runs after Serve returns
	// and before the time-series store and the store close, and ends every
	// open cursor and the leases they hold.
	q := query.New(st, &cfg)
	q.AttachTimeSeries(ts)
	defer q.Close()
	cmddoc.Register(reg, cat, ds, q, cmddoc.WithTimeSeries(ts))
	analytics.Register(reg, srv, &cfg, cat, q, analytics.WithTimeSeries(ts))
	if err := tscmd.Register(reg, srv, &cfg, ts); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if !st.ReadOnly() && cfg.ManualWALFlush {
		// Before Listen, so the line is in the log before the first command.
		log.Print(manualWALFlushWarning)
	}
	if !st.ReadOnly() && (cfg.Fsync == store.FsyncEverySec || cfg.ManualWALFlush) {
		// everysec syncs the WAL once a second. Under manual-wal-flush the
		// WAL sits in RocksDB's buffer until FlushWAL, so the ticker also
		// runs under fsync no, writing the buffer to the OS unsynced.
		quit, done := make(chan struct{}), make(chan struct{})
		go syncWAL(st, cfg.Fsync == store.FsyncEverySec, quit, done)
		defer func() {
			close(quit)
			<-done
		}()
	}

	addr, err := srv.Listen()
	if err != nil {
		return err
	}
	log.Printf("listening on %s, data in %s, fsync %s, engine %s %s", addr, st.Config().Dir, cfg.Fsync, st.Engine(), st.EngineVersion())
	logged := make(chan struct{})
	go func() {
		defer close(logged)
		select {
		case <-ctx.Done():
		case <-srv.Done():
		}
		log.Print("shutting down")
	}()
	err = srv.Serve(ctx)
	srv.Shutdown() // a no-op after a normal stop; closes srv.Done if Serve failed first
	<-logged
	if err != nil {
		return err
	}
	log.Print("stopped")
	return nil
}

// openStore opens the data directory, creating it when missing, or with
// --readonly opens that checkpoint directory without write access.
func openStore(cfg *config.Config) (*store.Store, error) {
	sc := store.Config{
		Dir:                   cfg.Dir,
		Engine:                cfg.Engine,
		BlockCacheBytes:       cfg.BlockCacheBytes(),
		AnalyticsCacheBytes:   cfg.AnalyticsCacheBytes(),
		WriteBufferBytes:      cfg.WriteBufferBytes(),
		BgIOBytesPerSec:       cfg.BgIOBytesPerSec(),
		Fsync:                 cfg.Fsync,
		MaxSnapshots:          cfg.MaxSnapshots,
		LeaseTTL:              cfg.LeaseTTL,
		LeaseMax:              cfg.LeaseMax,
		Statistics:            cfg.RocksStats,
		Clock:                 cfg.ClockFunc(),
		RateLimiterMode:       cfg.RateLimiterMode,
		RateLimiterNoAutoTune: !cfg.RateLimiterAutoTune,
		ManualWALFlush:        cfg.ManualWALFlush,
	}
	if cfg.ReadOnly != "" {
		sc.Dir = cfg.ReadOnly
		return store.OpenReadOnly(sc)
	}
	if err := os.MkdirAll(cfg.Dir, 0o750); err != nil {
		return nil, err
	}
	return store.Open(sc)
}

// manualWALFlushWarning is the startup line under --manual-wal-flush=yes
// (ts-performance-phase2.md section 2.3). SHUTDOWN, SIGTERM and SIGINT
// lose nothing, because run syncs the WAL before the store closes.
const manualWALFlushWarning = "manual-wal-flush is on: a process crash can lose about 1 s of acknowledged writes"

// syncWAL flushes the WAL once a second until quit closes, then closes
// done: with sync, the everysec policy, it also fsyncs it.
func syncWAL(st *store.Store, sync bool, quit <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-quit:
			return
		case <-t.C:
			if err := st.FlushWAL(sync); err != nil {
				log.Printf("WAL flush: %v", err)
			}
		}
	}
}
