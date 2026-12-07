package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"my-tiny-tsdb/query"
	"my-tiny-tsdb/server"
	"my-tiny-tsdb/storage"
)

func main() {
	var (
		dataPath      = flag.String("storageDataPath", "./tiny-tsdb-data", "path to TSDB data directory")
		listenAddr    = flag.String("httpListenAddr", ":8428", "HTTP listen address")
		retentionRaw  = flag.String("retentionPeriod", "", "data retention period (e.g. 30d, 720h; empty means unlimited)")
		flushInterval = flag.Duration("flushInterval", 500*time.Millisecond, "background flush interval")
		lookbackDelta = flag.Duration("lookbackDelta", 5*time.Minute, "PromQL instant query lookback delta")
	)
	flag.Parse()

	var retention time.Duration
	if *retentionRaw != "" {
		parsed, err := query.ParseDuration(*retentionRaw)
		if err != nil {
			log.Fatalf("invalid -retentionPeriod %q: %v", *retentionRaw, err)
		}
		retention = parsed
	}

	st, err := storage.OpenStorage(*dataPath, &storage.StorageOptions{
		RetentionPeriod: retention,
		FlushInterval:   *flushInterval,
	})
	if err != nil {
		log.Fatalf("open storage %q failed: %v", *dataPath, err)
	}

	eng := query.NewEngine(st, *lookbackDelta)
	apiHandler := server.NewServer(st, eng)
	httpSrv := &http.Server{
		Addr:              *listenAddr,
		Handler:           apiHandler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	stopCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("tiny-tsdb listening on %s (dataPath=%s, retention=%s)", *listenAddr, *dataPath, *retentionRaw)
		if serveErr := httpSrv.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	select {
	case <-stopCtx.Done():
		log.Printf("shutting down tiny-tsdb...")
	case serveErr := <-errCh:
		if serveErr != nil {
			log.Printf("http server error: %v", serveErr)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}
	if err := st.Close(); err != nil {
		log.Fatalf("close storage error: %v", err)
	}
	log.Printf("tiny-tsdb stopped cleanly")
}
