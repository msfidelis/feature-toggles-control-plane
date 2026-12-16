package hub

import (
	"testing"

	"control-plane/internal/toggle"
)

func snap(revision int64, keys ...string) *toggle.Snapshot {
	s := &toggle.Snapshot{Namespace: "ns", Revision: revision}
	for _, k := range keys {
		s.Toggles = append(s.Toggles, toggle.Toggle{Key: k, Revision: 1})
	}
	return s
}

func take(t *testing.T, s *Session, want Kind) Push {
	t.Helper()
	p, ok := s.Take()
	if !ok || p.Kind != want {
		t.Fatalf("push = %v (ok=%v), esperado %v", p.Kind, ok, want)
	}
	return p
}

func TestSessionPushKinds(t *testing.T) {
	s := newSession("ns", "c")
	if err := s.Ack(0); err == nil {
		t.Fatal("ACK antes de qualquer envio deveria falhar")
	}
	s.offer(snap(1, "a"), true) // o primeiro é INITIAL mesmo vindo do ticker
	take(t, s, Initial)

	s.offer(snap(1, "a"), false)
	if _, ok := s.Take(); ok {
		t.Fatal("revisão repetida não deveria gerar push")
	}

	// Cliente lento: a revisão 2 é substituída e o delta cobre 1→3.
	s.offer(snap(2, "a", "b"), false)
	s.offer(snap(3, "c"), false)
	p := take(t, s, Delta)
	if p.From != 1 || p.Snapshot.Revision != 3 || len(p.Upserted) != 1 || len(p.Removed) != 1 || p.Removed[0] != "a" {
		t.Fatalf("delta agrupado = %+v", p)
	}

	// Um push periódico pendente não se perde quando chega uma alteração.
	s.offer(snap(3, "c"), true)
	s.offer(snap(4, "c"), false)
	take(t, s, Periodic)

	if err := s.Ack(5); err == nil {
		t.Fatal("ACK de revisão futura deveria falhar")
	}
	if err := s.Nack(4, "x"); err != nil {
		t.Fatal(err)
	}
	s.offer(snap(4, "c"), false)
	if _, ok := s.Take(); ok {
		t.Fatal("NACK não pode provocar reenvio imediato")
	}
	s.offer(snap(5, "c"), false)
	take(t, s, Resync)
	s.offer(snap(6, "c"), false)
	take(t, s, Delta)

	// O pull é respondido mesmo sem mudança, uma única vez.
	s.requestPull()
	s.offer(snap(6, "c"), false)
	take(t, s, Pull)
	s.offer(snap(6, "c"), false)
	if _, ok := s.Take(); ok {
		t.Fatal("um pull não pode gerar duas respostas")
	}

	s.offer(snap(2), false) // banco restaurado de backup
	take(t, s, Resync)
}
