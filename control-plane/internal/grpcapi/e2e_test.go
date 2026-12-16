package grpcapi_test

import (
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "control-plane/gen/toggles/v1"
	"control-plane/internal/grpcapi"
	"control-plane/internal/hub"
	"control-plane/internal/restapi"
	"control-plane/internal/store"
	"control-plane/internal/store/bolt"
	"control-plane/internal/store/postgres"
)

type replica struct {
	http string
	grpc pb.ToggleDiscoveryServiceClient
	hub  *hub.Hub
}

func start(t *testing.T, st store.Store, interval time.Duration) *replica {
	log := slog.New(slog.DiscardHandler)
	h := hub.New(st, interval, log)
	go st.Watch(t.Context(), h.Notify)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpcapi.New(h, log, time.Hour)
	go srv.Serve(lis)
	web := httptest.NewServer(restapi.New(st, log))
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(); web.Close(); h.Close(); srv.Stop() })
	return &replica{http: web.URL, grpc: pb.NewToggleDiscoveryServiceClient(conn), hub: h}
}

func (r *replica) call(t *testing.T, method, path, body string, want int) {
	t.Helper()
	req, _ := http.NewRequest(method, strings.TrimSuffix(r.http+"/v1/namespaces/"+path, "/"), strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("%s %s = %d, esperado %d", method, path, resp.StatusCode, want)
	}
}

type stream struct {
	t *testing.T
	grpc.BidiStreamingClient[pb.StreamTogglesRequest, pb.StreamTogglesResponse]
}

func (r *replica) subscribe(t *testing.T, ns string) stream {
	t.Helper()
	s, err := r.grpc.StreamToggles(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s.Send(&pb.StreamTogglesRequest{Message: &pb.StreamTogglesRequest_Subscribe{
		Subscribe: &pb.Subscribe{Namespace: ns, ClientId: "c"}}})
	return stream{t, s}
}

func (s stream) next() *pb.StreamTogglesResponse {
	s.t.Helper()
	type result struct {
		m   *pb.StreamTogglesResponse
		err error
	}
	ch := make(chan result, 1)
	go func() { m, err := s.Recv(); ch <- result{m, err} }()
	select {
	case r := <-ch:
		if r.err != nil {
			s.t.Fatal(r.err)
		}
		return r.m
	case <-time.After(5 * time.Second):
		s.t.Fatal("nenhuma mensagem recebida")
		return nil
	}
}

func openBolt(t *testing.T) store.Store {
	st, err := bolt.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	return st
}

func TestInitialDeltaAndIsolation(t *testing.T) {
	r := start(t, openBolt(t), time.Hour)
	r.call(t, "POST", "ns/toggles", `{"key":"a","type":"bool","value":true}`, 201)
	s, other := r.subscribe(t, "ns"), r.subscribe(t, "other")
	if m := s.next().GetSnapshot(); m.GetReason() != pb.SnapshotReason_SNAPSHOT_REASON_INITIAL || len(m.Toggles) != 1 || !m.Toggles[0].GetBoolValue() {
		t.Fatalf("carga inicial = %v", m)
	}
	if m := other.next().GetSnapshot(); m == nil || m.Revision != 0 {
		t.Fatalf("namespace vazio = %v", m)
	}

	r.call(t, "PUT", "ns/toggles/a", `{"type":"bool","value":false}`, 200)
	if d := s.next().GetDelta(); d.GetFromRevision() != 1 || d.ToRevision != 2 || d.Upserted[0].GetBoolValue() {
		t.Fatalf("delta = %v", d)
	}
	r.call(t, "PUT", "ns/toggles/a", `{"type":"string","value":"x"}`, 409)
	r.call(t, "PUT", "ns/toggles/zzz", `{"type":"bool","value":true}`, 404)
	r.call(t, "POST", "ns/toggles", `{"key":"b","type":"bool","value":1}`, 400)
	r.call(t, "DELETE", "ns/toggles/a", "", 204)
	if d := s.next().GetDelta(); len(d.GetRemovedKeys()) != 1 {
		t.Fatalf("remoção = %v", d)
	}
	// A próxima mensagem de "other" é a sua, e não as alterações de "ns".
	r.call(t, "POST", "other/toggles", `{"key":"x","type":"json","value":{"p": 1}}`, 201)
	if d := other.next().GetDelta(); d.GetUpserted()[0].GetJsonValue() != `{"p":1}` {
		t.Fatalf("delta de other = %v", d)
	}
}

func TestCreateNamespace(t *testing.T) {
	r := start(t, openBolt(t), time.Hour)
	r.call(t, "POST", "", `{"name":"ns"}`, 201)
	r.call(t, "POST", "", `{"name":"ns"}`, 409)
	r.call(t, "POST", "", `{"name":"a b"}`, 400)
	r.call(t, "GET", "ns/toggles", "", 200)
}

func TestPeriodicPush(t *testing.T) {
	r := start(t, openBolt(t), 50*time.Millisecond)
	s := r.subscribe(t, "ns")
	s.next()
	for range 3 {
		if m := s.next().GetSnapshot(); m.GetReason() != pb.SnapshotReason_SNAPSHOT_REASON_PERIODIC {
			t.Fatalf("push = %v", m)
		}
	}
}

func TestPull(t *testing.T) {
	r := start(t, openBolt(t), time.Hour)
	r.call(t, "POST", "ns/toggles", `{"key":"a","type":"bool","value":true}`, 201)
	s, idle := r.subscribe(t, "ns"), r.subscribe(t, "ns")
	s.next()
	idle.next()
	for range 2 {
		s.Send(&pb.StreamTogglesRequest{Message: &pb.StreamTogglesRequest_Pull{Pull: &pb.Pull{}}})
		if m := s.next().GetSnapshot(); m.GetReason() != pb.SnapshotReason_SNAPSHOT_REASON_PULL || len(m.Toggles) != 1 {
			t.Fatalf("resposta ao pull = %v", m)
		}
	}
	// Quem não pediu não recebe nada: sua próxima mensagem é a mudança.
	r.call(t, "DELETE", "ns/toggles/a", "", 204)
	if d := idle.next().GetDelta(); d == nil {
		t.Fatal("o pull de um cliente chegou a outro")
	}
}

func TestProtocolErrorsAndShutdown(t *testing.T) {
	r := start(t, openBolt(t), time.Hour)
	ack := &pb.StreamTogglesRequest{Message: &pb.StreamTogglesRequest_Ack{Ack: &pb.Ack{Revision: 99}}}

	first, _ := r.grpc.StreamToggles(t.Context())
	first.Send(ack)
	if _, err := first.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ack sem subscribe: %v", err)
	}
	s := r.subscribe(t, "ns")
	s.next()
	s.Send(ack)
	if _, err := s.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ack de revisão desconhecida: %v", err)
	}
	s = r.subscribe(t, "ns")
	s.next()
	r.hub.Close()
	if _, err := s.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("encerramento: %v", err)
	}
}

func TestPropagationAcrossReplicas(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL não definido; use make test-postgres")
	}
	open := func() store.Store {
		st, err := postgres.Open(t.Context(), url, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(st.Close)
		return st
	}
	// Intervalo de 1h: só o NOTIFY pode levar a alteração de A para B.
	a, b := start(t, open(), time.Hour), start(t, open(), time.Hour)
	ns := "replicas-" + strings.ToLower(time.Now().Format("150405.000000"))
	s := b.subscribe(t, ns)
	s.next()
	time.Sleep(300 * time.Millisecond) // LISTEN de B estabelecido
	a.call(t, "POST", ns+"/toggles", `{"key":"a","type":"number","value":2.5}`, 201)
	if d := s.next().GetDelta(); d.GetUpserted()[0].GetNumberValue() != 2.5 {
		t.Fatalf("delta = %v", d)
	}
}
