package client

import (
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "data-plane/gen/toggles/v1"
)

func flag(key string, v bool) *pb.Toggle {
	return &pb.Toggle{Key: key, Value: &pb.Toggle_BoolValue{BoolValue: v}}
}

func snapshot(rev int64, toggles ...*pb.Toggle) *pb.StreamTogglesResponse {
	return &pb.StreamTogglesResponse{Message: &pb.StreamTogglesResponse_Snapshot{Snapshot: &pb.Snapshot{Revision: rev, Toggles: toggles}}}
}

func delta(from, to int64, removed []string, upserted ...*pb.Toggle) *pb.StreamTogglesResponse {
	return &pb.StreamTogglesResponse{Message: &pb.StreamTogglesResponse_Delta{
		Delta: &pb.Delta{FromRevision: from, ToRevision: to, Upserted: upserted, RemovedKeys: removed}}}
}

func TestApply(t *testing.T) {
	c := &Client{Out: io.Discard, RejectKey: "ruim"}
	for _, step := range []struct {
		name     string
		msg      *pb.StreamTogglesResponse
		ok       bool
		revision int64
		size     int
	}{
		{"snapshot", snapshot(1, flag("a", true), flag("b", true)), true, 1, 2},
		{"delta", delta(1, 3, []string{"b"}, flag("a", false), flag("c", true)), true, 3, 2},
		{"delta com lacuna", delta(4, 5, nil, flag("d", true)), false, 3, 2},
		{"delta rejeitado não aplica nada", delta(3, 4, []string{"a"}, flag("d", true), flag("ruim", true)), false, 3, 2},
		{"valor desconhecido", snapshot(9, &pb.Toggle{Key: "x"}), false, 3, 2},
		{"snapshot substitui tudo", snapshot(2, flag("z", true)), true, 2, 1},
	} {
		_, err := c.apply(step.msg)
		if (err == nil) != step.ok || c.revision != step.revision || len(c.toggles) != step.size {
			t.Fatalf("%s: err=%v revisão=%d toggles=%d", step.name, err, c.revision, len(c.toggles))
		}
	}
}

// recorder responde só ao subscribe e publica os pulls recebidos.
type recorder struct {
	pb.UnimplementedToggleDiscoveryServiceServer
	pulls chan struct{}
}

func (r *recorder) StreamToggles(s grpc.BidiStreamingServer[pb.StreamTogglesRequest, pb.StreamTogglesResponse]) error {
	for {
		m, err := s.Recv()
		if err != nil {
			return err
		}
		if m.GetSubscribe() != nil {
			s.Send(snapshot(1, flag("a", true)))
		}
		if m.GetPull() != nil {
			r.pulls <- struct{}{}
		}
	}
}

func TestPeriodicPull(t *testing.T) {
	for _, tc := range []struct {
		interval time.Duration
		want     int
	}{{20 * time.Millisecond, 3}, {0, 0}} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		r := &recorder{pulls: make(chan struct{}, 100)}
		srv := grpc.NewServer()
		pb.RegisterToggleDiscoveryServiceServer(srv, r)
		go srv.Serve(lis)
		defer srv.Stop()
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		c := &Client{Conn: conn, Namespace: "ns", ClientID: "c", PullInterval: tc.interval,
			Out: io.Discard, Log: slog.New(slog.DiscardHandler)}
		go c.Run(t.Context())
		// Pulls sem resposta não interrompem os seguintes.
		for range tc.want {
			select {
			case <-r.pulls:
			case <-time.After(5 * time.Second):
				t.Fatal("pull não enviado")
			}
		}
		if tc.want == 0 {
			select {
			case <-r.pulls:
				t.Fatal("pull enviado com intervalo zero")
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
}
