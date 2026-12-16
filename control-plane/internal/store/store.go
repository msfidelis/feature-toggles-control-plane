// Package store define o contrato de persistência do control plane.
package store

import (
	"context"
	"time"

	"control-plane/internal/toggle"
)

// Store persiste toggles. Toda escrita incrementa a revisão do namespace na
// mesma transação e produz um aviso em Watch depois do commit.
type Store interface {
	Create(ctx context.Context, t toggle.Toggle) (toggle.Toggle, error)
	Update(ctx context.Context, t toggle.Toggle) (toggle.Toggle, error)
	Delete(ctx context.Context, namespace, key string) error
	Get(ctx context.Context, namespace, key string) (toggle.Toggle, error)

	// Snapshot lê revisão e toggles de forma consistente. Um namespace
	// inexistente equivale a um vazio na revisão 0.
	Snapshot(ctx context.Context, namespace string) (*toggle.Snapshot, error)
	Namespaces(ctx context.Context) ([]string, error)
	// CreateNamespace cria um namespace vazio na revisão 0. Não gera aviso:
	// para os clientes, ele já equivalia a um namespace vazio.
	CreateNamespace(ctx context.Context, name string) error

	// Watch bloqueia até ctx terminar e chama fn com o namespace alterado.
	// String vazia significa "avisos podem ter sido perdidos, releia tudo".
	Watch(ctx context.Context, fn func(namespace string))

	// PublishSessions substitui as sessões conhecidas de uma réplica e
	// descarta as de réplicas que não publicam há mais de ttl.
	PublishSessions(ctx context.Context, replicaID string, sessions []ClientSession, ttl time.Duration) error
	ListSessions(ctx context.Context, namespace string) ([]ClientSession, error)

	Ping(ctx context.Context) error
	Close()
}

// ClientSession descreve um data plane conectado e o que ele confirmou.
type ClientSession struct {
	SessionID      string     `json:"session_id"`
	ReplicaID      string     `json:"replica_id"`
	Namespace      string     `json:"namespace"`
	ClientID       string     `json:"client_id"`
	SentRevision   int64      `json:"sent_revision"`
	AckedRevision  int64      `json:"acked_revision"`
	LastAckAt      *time.Time `json:"last_ack_at"`
	NackedRevision *int64     `json:"nacked_revision,omitempty"`
	NackError      string     `json:"nack_error,omitempty"`
	ConnectedAt    time.Time  `json:"connected_at"`
}
