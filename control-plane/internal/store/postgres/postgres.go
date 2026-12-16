// Package postgres é o driver principal. Suporta N réplicas do control plane,
// usando LISTEN/NOTIFY para propagar alterações entre elas.
package postgres

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"control-plane/internal/store"
	"control-plane/internal/toggle"
)

//go:embed schema.sql
var schema string

const (
	channel = "toggle_changes"
	// migrationLock evita que réplicas criem o schema ao mesmo tempo.
	migrationLock = 7_203_114
	listenRetry   = time.Second
	// listenProbe limita o tempo para notar uma conexão LISTEN morta.
	listenProbe = 15 * time.Second
)

const columns = `namespace, key, type, value::text, description, revision, created_at, updated_at`

type Store struct {
	pool *pgxpool.Pool
	log  *slog.Logger
}

var _ store.Store = (*Store)(nil)

func Open(ctx context.Context, url string, log *slog.Logger) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	s := &Store{pool: pool, log: log}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema, pgx.QueryExecModeSimpleProtocol)
		return err
	})
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("aplicando schema: %w", err)
	}
	return s, nil
}

// write incrementa a revisão, executa fn e enfileira o NOTIFY em uma única
// transação. O UPDATE bloqueia a linha do namespace até o commit, então as
// revisões ficam visíveis na mesma ordem em que foram atribuídas.
func (s *Store) write(ctx context.Context, namespace string, fn func(tx pgx.Tx, revision int64) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var revision int64
		err := tx.QueryRow(ctx, `
			INSERT INTO namespaces (name, revision) VALUES ($1, 1)
			ON CONFLICT (name) DO UPDATE SET revision = namespaces.revision + 1
			RETURNING revision`, namespace).Scan(&revision)
		if err != nil {
			return err
		}
		if err := fn(tx, revision); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `SELECT pg_notify($1, $2)`, channel, namespace)
		return err
	})
}

func (s *Store) Create(ctx context.Context, t toggle.Toggle) (toggle.Toggle, error) {
	var out toggle.Toggle
	err := s.write(ctx, t.Namespace, func(tx pgx.Tx, revision int64) (err error) {
		out, err = scan(tx.QueryRow(ctx, `
			INSERT INTO toggles (namespace, key, type, value, description, revision)
			VALUES ($1, $2, $3, $4::text::json, $5, $6)
			ON CONFLICT DO NOTHING
			RETURNING `+columns, t.Namespace, t.Key, t.Type, string(t.Value), t.Description, revision))
		if errors.Is(err, pgx.ErrNoRows) {
			return toggle.ErrAlreadyExists
		}
		return err
	})
	return out, err
}

func (s *Store) Update(ctx context.Context, t toggle.Toggle) (toggle.Toggle, error) {
	var out toggle.Toggle
	err := s.write(ctx, t.Namespace, func(tx pgx.Tx, revision int64) error {
		// A linha do namespace já está bloqueada: ninguém altera o toggle
		// entre esta leitura e o UPDATE.
		var current toggle.Type
		err := tx.QueryRow(ctx, `SELECT type FROM toggles WHERE namespace = $1 AND key = $2`,
			t.Namespace, t.Key).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) {
			return toggle.ErrNotFound
		}
		if err != nil {
			return err
		}
		if current != t.Type {
			return toggle.ErrTypeMismatch
		}
		out, err = scan(tx.QueryRow(ctx, `
			UPDATE toggles SET value = $3::text::json, description = $4, revision = $5, updated_at = now()
			WHERE namespace = $1 AND key = $2
			RETURNING `+columns, t.Namespace, t.Key, string(t.Value), t.Description, revision))
		return err
	})
	return out, err
}

func (s *Store) Delete(ctx context.Context, namespace, key string) error {
	return s.write(ctx, namespace, func(tx pgx.Tx, _ int64) error {
		tag, err := tx.Exec(ctx, `DELETE FROM toggles WHERE namespace = $1 AND key = $2`, namespace, key)
		if err == nil && tag.RowsAffected() == 0 {
			return toggle.ErrNotFound
		}
		return err
	})
}

func (s *Store) Get(ctx context.Context, namespace, key string) (toggle.Toggle, error) {
	t, err := scan(s.pool.QueryRow(ctx, `SELECT `+columns+` FROM toggles WHERE namespace = $1 AND key = $2`, namespace, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return t, toggle.ErrNotFound
	}
	return t, err
}

func (s *Store) Snapshot(ctx context.Context, namespace string) (*toggle.Snapshot, error) {
	snap := &toggle.Snapshot{Namespace: namespace, Toggles: []toggle.Toggle{}}
	// REPEATABLE READ: revisão e toggles precisam vir da mesma visão do banco.
	opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := pgx.BeginTxFunc(ctx, s.pool, opts, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT revision FROM namespaces WHERE name = $1`, namespace).Scan(&snap.Revision)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT `+columns+` FROM toggles WHERE namespace = $1 ORDER BY key COLLATE "C"`, namespace)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			t, err := scan(rows)
			if err != nil {
				return err
			}
			snap.Toggles = append(snap.Toggles, t)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return snap, nil
}

func (s *Store) Namespaces(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT name FROM namespaces ORDER BY name COLLATE "C"`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *Store) CreateNamespace(ctx context.Context, name string) error {
	tag, err := s.pool.Exec(ctx, `INSERT INTO namespaces (name, revision) VALUES ($1, 0) ON CONFLICT DO NOTHING`, name)
	if err == nil && tag.RowsAffected() == 0 {
		return toggle.ErrNamespaceExists
	}
	return err
}

func (s *Store) Watch(ctx context.Context, fn func(string)) {
	for ctx.Err() == nil {
		err := s.listen(ctx, fn)
		if ctx.Err() != nil {
			return
		}
		s.log.Warn("LISTEN interrompido, reconectando", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(listenRetry):
		}
	}
}

func (s *Store) listen(ctx context.Context, fn func(string)) error {
	// Conexão dedicada: LISTEN é um estado da sessão do Postgres.
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `LISTEN `+channel); err != nil {
		return err
	}
	s.log.Info("escutando alterações", "channel", channel)
	fn("") // avisos emitidos enquanto não havia LISTEN foram perdidos
	for {
		waitCtx, cancel := context.WithTimeout(ctx, listenProbe)
		n, err := conn.WaitForNotification(waitCtx)
		idle := waitCtx.Err() != nil && ctx.Err() == nil
		cancel()
		switch {
		case err == nil:
			fn(n.Payload)
		case idle:
			pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := conn.Ping(pingCtx)
			cancel()
			if err != nil {
				return err
			}
		default:
			return err
		}
	}
}

func (s *Store) PublishSessions(ctx context.Context, replicaID string, sessions []store.ClientSession, ttl time.Duration) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `DELETE FROM client_sessions WHERE replica_id = $1 OR reported_at < now() - $2::interval`, replicaID, ttl)
		if err != nil || len(sessions) == 0 {
			return err
		}
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"client_sessions"},
			[]string{"session_id", "replica_id", "namespace", "client_id", "sent_revision", "acked_revision",
				"last_ack_at", "nacked_revision", "nack_error", "connected_at"},
			pgx.CopyFromSlice(len(sessions), func(i int) ([]any, error) {
				c := sessions[i]
				return []any{c.SessionID, replicaID, c.Namespace, c.ClientID, c.SentRevision, c.AckedRevision,
					c.LastAckAt, c.NackedRevision, c.NackError, c.ConnectedAt}, nil
			}))
		return err
	})
}

func (s *Store) ListSessions(ctx context.Context, namespace string) ([]store.ClientSession, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT session_id, replica_id, namespace, client_id, sent_revision, acked_revision,
		       last_ack_at, nacked_revision, nack_error, connected_at
		FROM client_sessions WHERE namespace = $1 ORDER BY client_id, session_id`, namespace)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[store.ClientSession])
}

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }
func (s *Store) Close()                         { s.pool.Close() }

func scan(row pgx.Row) (toggle.Toggle, error) {
	var (
		t     toggle.Toggle
		value string
	)
	err := row.Scan(&t.Namespace, &t.Key, &t.Type, &value, &t.Description, &t.Revision, &t.CreatedAt, &t.UpdatedAt)
	t.Value = []byte(value)
	t.CreatedAt, t.UpdatedAt = t.CreatedAt.UTC(), t.UpdatedAt.UTC()
	return t, err
}
