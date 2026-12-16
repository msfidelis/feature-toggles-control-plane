package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"control-plane/internal/env"
	"control-plane/internal/grpcapi"
	"control-plane/internal/hub"
	"control-plane/internal/restapi"
	"control-plane/internal/store"
	"control-plane/internal/store/bolt"
	"control-plane/internal/store/postgres"
)

const (
	shutdownTimeout = 10 * time.Second
	sessionsEvery   = 2 * time.Second
	sessionsTTL     = 15 * time.Second
)

func main() {
	level := slog.LevelInfo
	if err := level.UnmarshalText([]byte(env.String("LOG_LEVEL", "info"))); err != nil {
		fmt.Fprintln(os.Stderr, "LOG_LEVEL:", err)
		os.Exit(1)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, log); err != nil {
		log.Error("control plane encerrado com erro", "error", err)
		os.Exit(1)
	}
}

func openStore(ctx context.Context, log *slog.Logger) (store.Store, error) {
	switch driver := env.String("STORE_DRIVER", "postgres"); driver {
	case "postgres":
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		return postgres.Open(ctx, env.String("DATABASE_URL", "postgres://toggles:toggles@localhost:5432/toggles"), log)
	case "bbolt":
		return bolt.Open(env.String("BBOLT_PATH", "toggles.db"))
	default:
		return nil, fmt.Errorf("STORE_DRIVER desconhecido: %q (use postgres ou bbolt)", driver)
	}
}

func run(ctx context.Context, log *slog.Logger) error {
	hostname, _ := os.Hostname()
	replicaID := env.String("REPLICA_ID", hostname)
	log = log.With("replica_id", replicaID)
	interval, err := env.Duration("PUSH_INTERVAL", 30*time.Second)
	if err != nil {
		return err
	}
	maxConnAge, err := env.Duration("MAX_CONNECTION_AGE", 30*time.Minute)
	if err != nil {
		return err
	}

	st, err := openStore(ctx, log)
	if err != nil {
		return fmt.Errorf("abrindo store: %w", err)
	}
	defer st.Close()

	h := hub.New(st, interval, log)
	defer h.Close()
	background, cancel := context.WithCancel(context.Background())
	watchDone, sessionsDone := make(chan struct{}), make(chan struct{})
	go func() { defer close(watchDone); st.Watch(background, h.Notify) }()
	go func() { defer close(sessionsDone); publishSessions(background, st, h, replicaID, log) }()
	defer func() { cancel(); <-watchDone; <-sessionsDone }()

	grpcLis, err := net.Listen("tcp", env.String("GRPC_ADDR", ":9090"))
	if err != nil {
		return err
	}
	httpLis, err := net.Listen("tcp", env.String("HTTP_ADDR", ":8080"))
	if err != nil {
		return err
	}
	grpcSrv := grpcapi.New(h, log, maxConnAge)
	httpSrv := &http.Server{
		Handler:           restapi.New(st, log),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second,
	}
	failed := make(chan error, 2)
	go func() { failed <- grpcSrv.Serve(grpcLis) }()
	go func() { failed <- httpSrv.Serve(httpLis) }()
	log.Info("control plane pronto", "grpc", grpcLis.Addr().String(), "http", httpLis.Addr().String(), "push_interval", interval.String())

	var serveErr error
	select {
	case <-ctx.Done():
		log.Info("encerrando")
	case serveErr = <-failed:
	}
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelShutdown()
	httpErr := httpSrv.Shutdown(shutdownCtx)
	// Streams não terminam sozinhos: fechar o hub encerra cada um com
	// Unavailable, e só então GracefulStop consegue concluir.
	h.Close()
	force := time.AfterFunc(shutdownTimeout, grpcSrv.Stop)
	defer force.Stop()
	grpcSrv.GracefulStop()
	return errors.Join(serveErr, httpErr)
}

// publishSessions compartilha as sessões locais para que qualquer réplica
// responda por todos os clientes. Na saída, remove as próprias.
func publishSessions(ctx context.Context, st store.Store, h *hub.Hub, replicaID string, log *slog.Logger) {
	publish := func(sessions []store.ClientSession) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := st.PublishSessions(ctx, replicaID, sessions, sessionsTTL); err != nil {
			log.Warn("falha ao publicar sessões", "error", err)
		}
	}
	ticker := time.NewTicker(sessionsEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			publish(nil)
			return
		case <-ticker.C:
			publish(h.Sessions())
		}
	}
}
