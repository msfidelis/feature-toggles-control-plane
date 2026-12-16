package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"data-plane/internal/client"
)

func main() {
	hostname, _ := os.Hostname()
	addr := flag.String("addr", envOr("CONTROL_PLANE_ADDR", "localhost:9090"), "endereço gRPC do control plane")
	namespace := flag.String("namespace", envOr("NAMESPACE", "default"), "namespace a assinar")
	clientID := flag.String("client-id", envOr("CLIENT_ID", hostname), "identificador deste data plane")
	rejectKey := flag.String("reject-key", envOr("REJECT_KEY", ""), "responde NACK a mensagens com esta chave (demonstração)")
	pullText := flag.String("pull-interval", envOr("PULL_INTERVAL", "60s"), "intervalo do pull proativo; 0 desativa")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	pullInterval, err := time.ParseDuration(*pullText)
	if err != nil || pullInterval < 0 {
		log.Error("pull-interval inválido", "value", *pullText, "error", err)
		os.Exit(1)
	}

	connBackoff := backoff.DefaultConfig
	connBackoff.MaxDelay = 5 * time.Second // o padrão de 120s atrasaria a volta
	conn, err := grpc.NewClient(*addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: connBackoff, MinConnectTimeout: 5 * time.Second}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 20 * time.Second, Timeout: 10 * time.Second}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32<<20)),
	)
	if err != nil {
		log.Error("endereço inválido", "error", err)
		os.Exit(1)
	}
	defer conn.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("data plane iniciado", "addr", *addr, "namespace", *namespace, "client_id", *clientID, "pull_interval", pullInterval.String())
	(&client.Client{
		Conn: conn, Namespace: *namespace, ClientID: *clientID, PullInterval: pullInterval,
		RejectKey: *rejectKey, Out: os.Stdout, Log: log,
	}).Run(ctx)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
