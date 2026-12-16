// Package grpcapi expõe o stream bidirecional usado pelos data planes.
package grpcapi

import (
	"errors"
	"io"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	pb "control-plane/gen/toggles/v1"
	"control-plane/internal/hub"
	"control-plane/internal/toggle"
)

const (
	subscribeTimeout = 10 * time.Second
	maxNackError     = 512
)

type Server struct {
	pb.UnimplementedToggleDiscoveryServiceServer
	hub *hub.Hub
	log *slog.Logger
}

// New cria o servidor gRPC. maxConnAge recicla conexões para que os clientes se
// redistribuam entre réplicas depois de um scale-out.
func New(h *hub.Hub, log *slog.Logger, maxConnAge time.Duration) *grpc.Server {
	srv := grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time: 20 * time.Second, Timeout: 10 * time.Second,
			MaxConnectionAge: maxConnAge, MaxConnectionAgeGrace: 5 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second}),
	)
	pb.RegisterToggleDiscoveryServiceServer(srv, &Server{hub: h, log: log})
	return srv
}

func (s *Server) StreamToggles(stream grpc.BidiStreamingServer[pb.StreamTogglesRequest, pb.StreamTogglesResponse]) error {
	// Recv não aceita prazo, então roda à parte. Ao retornar deste método, o
	// gRPC cancela o stream e libera a goroutine.
	ctx := stream.Context()
	incoming := make(chan *pb.StreamTogglesRequest)
	recvErr := make(chan error, 1)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			select {
			case incoming <- msg:
			case <-ctx.Done():
				return
			}
		}
	}()

	var sub *pb.Subscribe
	select {
	case msg := <-incoming:
		if sub = msg.GetSubscribe(); sub == nil {
			return status.Error(codes.InvalidArgument, "a primeira mensagem deve ser subscribe")
		}
	case err := <-recvErr:
		return endOfStream(err)
	case <-time.After(subscribeTimeout):
		return status.Error(codes.DeadlineExceeded, "subscribe não recebido a tempo")
	case <-s.hub.Done():
		return errShutdown
	}
	if err := errors.Join(toggle.ValidateName("namespace", sub.Namespace), toggle.ValidateName("client_id", sub.ClientId)); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	session, err := s.hub.Subscribe(sub.Namespace, sub.ClientId)
	if err != nil {
		return errShutdown
	}
	defer s.hub.Unsubscribe(session)

	log := s.log.With("namespace", sub.Namespace, "client_id", sub.ClientId, "session_id", session.ID())
	log.Info("data plane conectado")
	defer log.Info("data plane desconectado")

	// ACKs são tratados em paralelo: um Send bloqueado pelo controle de fluxo
	// não pode impedir a leitura das confirmações.
	acks := make(chan error, 1)
	go func() { acks <- s.receive(ctx, session, log, incoming, recvErr) }()

	for {
		select {
		case <-s.hub.Done():
			return errShutdown
		case err := <-acks:
			return err
		case <-session.Ready():
			push, ok := session.Take()
			if !ok {
				continue
			}
			if err := stream.Send(encode(push)); err != nil {
				return err
			}
			log.Debug("push enviado", "kind", push.Kind, "revision", push.Snapshot.Revision)
		}
	}
}

var errShutdown = status.Error(codes.Unavailable, "control plane encerrando")

func endOfStream(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}
