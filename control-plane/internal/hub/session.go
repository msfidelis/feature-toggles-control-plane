package hub

import (
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"control-plane/internal/store"
	"control-plane/internal/toggle"
)

type Kind int

const (
	Initial Kind = iota
	Periodic
	Resync
	Pull
	Delta
)

func (k Kind) String() string {
	return [...]string{"INITIAL", "PERIODIC", "RESYNC", "PULL", "DELTA"}[k]
}

// Push é a próxima mensagem para um cliente. From, Upserted e Removed só são
// preenchidos quando Kind é Delta.
type Push struct {
	Kind     Kind
	Snapshot *toggle.Snapshot
	From     int64
	Upserted []toggle.Toggle
	Removed  []string
}

var ErrUnknownRevision = errors.New("revisão nunca enviada neste stream")

// Session guarda o estado de um stream. Há no máximo um snapshot pendente, e o
// mais novo substitui o anterior: um cliente lento pula revisões intermediárias
// sem acumular memória nem atrasar os demais.
type Session struct {
	namespace string
	ready     chan struct{}

	mu      sync.Mutex
	pending *toggle.Snapshot
	full    bool // o próximo push deve ser completo
	pull    bool // o cliente pediu o estado completo
	resync  bool // o cliente rejeitou algo: delta não é mais seguro
	last    *toggle.Snapshot
	maxSent int64
	info    store.ClientSession
}

func newSession(namespace, clientID string) *Session {
	return &Session{
		namespace: namespace,
		ready:     make(chan struct{}, 1),
		info: store.ClientSession{
			SessionID: rand.Text(), Namespace: namespace, ClientID: clientID, ConnectedAt: time.Now().UTC(),
		},
	}
}

func (s *Session) ID() string { return s.info.SessionID }

// Ready sinaliza que Take pode ter algo a entregar.
func (s *Session) Ready() <-chan struct{} { return s.ready }

func (s *Session) offer(snap *toggle.Snapshot, full bool) {
	s.mu.Lock()
	s.pending = snap
	s.full = s.full || full
	s.mu.Unlock()
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

// Take consome o snapshot pendente e decide entre envio completo, delta ou nada.
func (s *Session) Take() (Push, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next, prev, full := s.pending, s.last, s.full
	if next == nil {
		return Push{}, false
	}
	s.pending, s.full = nil, false

	p := Push{Snapshot: next}
	switch {
	case prev == nil:
		p.Kind = Initial
	case s.pull:
		p.Kind = Pull
	case full:
		p.Kind = Periodic
	case next.Revision == prev.Revision:
		return Push{}, false
	case s.resync || next.Revision < prev.Revision: // revisão menor: banco restaurado
		p.Kind = Resync
	default:
		p.Kind = Delta
		p.From = prev.Revision
		p.Upserted, p.Removed = toggle.Diff(prev, next)
	}
	if p.Kind != Delta { // qualquer snapshot completo atende a um pull pendente
		s.resync, s.pull = false, false
	}
	s.last = next
	s.maxSent = max(s.maxSent, next.Revision)
	s.info.SentRevision = next.Revision
	return p, true
}

func (s *Session) requestPull() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pull = true
}

func (s *Session) Ack(revision int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(revision); err != nil {
		return err
	}
	now := time.Now().UTC()
	s.info.AckedRevision, s.info.LastAckAt = revision, &now
	s.info.NackedRevision, s.info.NackError = nil, ""
	return nil
}

// Nack não dispara reenvio imediato, o que criaria um laço com um cliente que
// sempre rejeita. O próximo push, por alteração ou periódico, será completo.
func (s *Session) Nack(revision int64, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.check(revision); err != nil {
		return err
	}
	s.resync = true
	s.info.NackedRevision, s.info.NackError = &revision, reason
	return nil
}

func (s *Session) check(revision int64) error {
	if s.last == nil || revision < 0 || revision > s.maxSent {
		return ErrUnknownRevision
	}
	return nil
}

func (s *Session) status() store.ClientSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.info
}
