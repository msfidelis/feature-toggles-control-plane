// Package hub distribui snapshots aos data planes conectados nesta réplica.
//
// Avisos de alteração não carregam dados: apenas acordam o tópico do namespace,
// que relê o estado atual. Assim, avisos duplicados, agrupados ou perdidos não
// corrompem o estado dos clientes.
package hub

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"control-plane/internal/store"
	"control-plane/internal/toggle"
)

const (
	loadTimeout = 5 * time.Second
	loadRetry   = time.Second
)

var ErrClosed = errors.New("hub encerrado")

type Loader interface {
	Snapshot(ctx context.Context, namespace string) (*toggle.Snapshot, error)
}

type Hub struct {
	loader   Loader
	interval time.Duration
	log      *slog.Logger

	ctx    context.Context // encerrado por Close
	cancel context.CancelFunc

	mu     sync.Mutex
	topics map[string]*topic
}

// topic existe enquanto o namespace tiver ao menos uma sessão nesta réplica.
type topic struct {
	namespace string
	wake      chan struct{}
	cancel    context.CancelFunc
	sessions  map[*Session]struct{} // protegido por Hub.mu
}

// New cria um hub que reenvia o estado completo a cada interval.
func New(loader Loader, interval time.Duration, log *slog.Logger) *Hub {
	ctx, cancel := context.WithCancel(context.Background())
	return &Hub{loader: loader, interval: interval, log: log, ctx: ctx, cancel: cancel, topics: map[string]*topic{}}
}

// Subscribe registra a sessão antes de acordar o tópico. Uma alteração
// concorrente cai na leitura atual ou deixa um novo aviso pendente.
func (h *Hub) Subscribe(namespace, clientID string) (*Session, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx.Err() != nil {
		return nil, ErrClosed
	}
	t, ok := h.topics[namespace]
	if !ok {
		ctx, cancel := context.WithCancel(h.ctx)
		t = &topic{namespace: namespace, wake: make(chan struct{}, 1), cancel: cancel, sessions: map[*Session]struct{}{}}
		h.topics[namespace] = t
		go h.run(ctx, t)
	}
	s := newSession(namespace, clientID)
	t.sessions[s] = struct{}{}
	t.notify()
	return s, nil
}

func (h *Hub) Unsubscribe(s *Session) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t, ok := h.topics[s.namespace]
	if !ok {
		return
	}
	delete(t.sessions, s)
	if len(t.sessions) == 0 {
		t.cancel()
		delete(h.topics, s.namespace)
	}
}

// Notify avisa que namespace mudou; vazio acorda todos os tópicos.
func (h *Hub) Notify(namespace string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if namespace != "" {
		if t, ok := h.topics[namespace]; ok {
			t.notify()
		}
		return
	}
	for _, t := range h.topics {
		t.notify()
	}
}

// Pull atende ao pedido de estado completo de um cliente. Passa pelo tópico, e
// não por uma leitura própria, para que pedidos simultâneos sejam agrupados.
func (h *Hub) Pull(s *Session) {
	s.requestPull()
	h.Notify(s.namespace)
}

func (h *Hub) Sessions() []store.ClientSession {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []store.ClientSession
	for _, t := range h.topics {
		for s := range t.sessions {
			out = append(out, s.status())
		}
	}
	return out
}

func (h *Hub) Done() <-chan struct{} { return h.ctx.Done() }

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cancel()
}

// notify nunca bloqueia: um aviso já pendente cobre o atual.
func (t *topic) notify() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// run faz uma leitura do banco por evento, seja qual for o número de sessões.
func (h *Hub) run(ctx context.Context, t *topic) {
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()
	var (
		retry <-chan time.Time
		full  bool
	)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.wake:
		case <-retry:
		case <-ticker.C:
			full = true
		}
		loadCtx, cancel := context.WithTimeout(ctx, loadTimeout)
		snap, err := h.loader.Snapshot(loadCtx, t.namespace)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				h.log.Error("falha ao ler snapshot; clientes mantêm o último estado", "namespace", t.namespace, "error", err)
			}
			retry = time.After(loadRetry)
			continue
		}
		h.mu.Lock()
		for s := range t.sessions {
			s.offer(snap, full)
		}
		h.mu.Unlock()
		retry, full = nil, false
	}
}
