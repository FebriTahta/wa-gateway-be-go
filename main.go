package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
	waLog "go.mau.fi/whatsmeow/util/log"

	"whatsapp-whatsmeow/backend/internal/api"
	"whatsapp-whatsmeow/backend/internal/wa"
)

func main() {
	addr := env("ADDR", ":8090")
	dbPath := env("DB_PATH", "whatsapp.db")
	var corsOrigins []string
	for _, o := range strings.Split(env("CORS_ORIGINS", "http://localhost:3000,http://localhost:3001"), ",") {
		// Browsers send the origin without a trailing slash; tolerate "https://a.com/ , ...".
		if o = strings.TrimRight(strings.TrimSpace(o), "/"); o != "" {
			corsOrigins = append(corsOrigins, o)
		}
	}
	log.Printf("CORS origins: %s", strings.Join(corsOrigins, ", "))
	logLevel := env("LOG_LEVEL", "INFO")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	manager, err := wa.NewManager(ctx, dbPath, waLog.Stdout("WA", logLevel, true))
	if err != nil {
		log.Fatalf("init whatsapp: %v", err)
	}
	defer manager.Close()

	if err := manager.Start(); err != nil {
		log.Printf("reconnect gagal: %v", err)
	}

	srv := &http.Server{
		Addr:              addr,
		Handler:           api.NewServer(manager, corsOrigins).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// Cancel open SSE streams on shutdown instead of waiting for them.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	go func() {
		log.Printf("API berjalan di %s", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
