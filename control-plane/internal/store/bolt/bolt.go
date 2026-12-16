// Package bolt é o driver embarcado. O bbolt bloqueia o arquivo por processo,
// portanto só serve a uma réplica do control plane.
package bolt

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"

	"control-plane/internal/store"
	"control-plane/internal/toggle"
)

// Layout: namespaces/<namespace>/{revision, toggles/<key> = JSON}
var (
	bucketNamespaces = []byte("namespaces")
	bucketToggles    = []byte("toggles")
	keyRevision      = []byte("revision")
)

type Store struct {
	db *bbolt.DB

	mu       sync.Mutex
	watchers map[int]func(string)
	nextID   int
	sessions []store.ClientSession // efêmeras: só existe um processo
}

var _ store.Store = (*Store)(nil)

func Open(path string) (*Store, error) {
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: time.Second})
	if errors.Is(err, bolterrors.ErrTimeout) {
		return nil, fmt.Errorf("%s está em uso por outro processo; o driver bbolt aceita só uma réplica: %w", path, err)
	}
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(bucketNamespaces)
		return err
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, watchers: map[int]func(string){}}, nil
}

func (s *Store) write(namespace string, fn func(toggles *bbolt.Bucket, revision int64) error) error {
	err := s.db.Update(func(tx *bbolt.Tx) error {
		ns, err := tx.Bucket(bucketNamespaces).CreateBucketIfNotExists([]byte(namespace))
		if err != nil {
			return err
		}
		toggles, err := ns.CreateBucketIfNotExists(bucketToggles)
		if err != nil {
			return err
		}
		revision := readRevision(ns) + 1
		if err := ns.Put(keyRevision, binary.BigEndian.AppendUint64(nil, uint64(revision))); err != nil {
			return err
		}
		return fn(toggles, revision)
	})
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, notify := range s.watchers {
		notify(namespace)
	}
	return nil
}

func (s *Store) Create(_ context.Context, t toggle.Toggle) (toggle.Toggle, error) {
	err := s.write(t.Namespace, func(b *bbolt.Bucket, revision int64) error {
		if b.Get([]byte(t.Key)) != nil {
			return toggle.ErrAlreadyExists
		}
		t.Revision = revision
		t.CreatedAt = now()
		t.UpdatedAt = t.CreatedAt
		return put(b, t)
	})
	return t, err
}

func (s *Store) Update(_ context.Context, t toggle.Toggle) (toggle.Toggle, error) {
	err := s.write(t.Namespace, func(b *bbolt.Bucket, revision int64) error {
		current, err := get(b, t.Key)
		if err != nil {
			return err
		}
		if current.Type != t.Type {
			return toggle.ErrTypeMismatch
		}
		t.Revision = revision
		t.CreatedAt = current.CreatedAt
		t.UpdatedAt = now()
		return put(b, t)
	})
	return t, err
}

func (s *Store) Delete(_ context.Context, namespace, key string) error {
	return s.write(namespace, func(b *bbolt.Bucket, _ int64) error {
		if b.Get([]byte(key)) == nil {
			return toggle.ErrNotFound
		}
		return b.Delete([]byte(key))
	})
}

func (s *Store) Get(_ context.Context, namespace, key string) (t toggle.Toggle, err error) {
	err = s.db.View(func(tx *bbolt.Tx) error {
		ns := tx.Bucket(bucketNamespaces).Bucket([]byte(namespace))
		if ns == nil {
			return toggle.ErrNotFound
		}
		t, err = get(ns.Bucket(bucketToggles), key)
		return err
	})
	return t, err
}

func (s *Store) Snapshot(_ context.Context, namespace string) (*toggle.Snapshot, error) {
	snap := &toggle.Snapshot{Namespace: namespace, Toggles: []toggle.Toggle{}}
	err := s.db.View(func(tx *bbolt.Tx) error {
		ns := tx.Bucket(bucketNamespaces).Bucket([]byte(namespace))
		if ns == nil {
			return nil
		}
		snap.Revision = readRevision(ns)
		return ns.Bucket(bucketToggles).ForEach(func(_, v []byte) error {
			var t toggle.Toggle
			if err := json.Unmarshal(v, &t); err != nil {
				return err
			}
			snap.Toggles = append(snap.Toggles, t)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return snap, nil
}

func (s *Store) Namespaces(context.Context) ([]string, error) {
	names := []string{}
	err := s.db.View(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketNamespaces).ForEachBucket(func(k []byte) error {
			names = append(names, string(k))
			return nil
		})
	})
	return names, err
}

func (s *Store) CreateNamespace(_ context.Context, name string) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		ns, err := tx.Bucket(bucketNamespaces).CreateBucket([]byte(name))
		if errors.Is(err, bolterrors.ErrBucketExists) {
			return toggle.ErrNamespaceExists
		}
		if err != nil {
			return err
		}
		_, err = ns.CreateBucket(bucketToggles)
		return err
	})
}

func (s *Store) Watch(ctx context.Context, fn func(string)) {
	s.mu.Lock()
	id := s.nextID
	s.nextID++
	s.watchers[id] = fn
	s.mu.Unlock()

	fn("") // escritas anteriores ao registro não foram avisadas
	<-ctx.Done()

	s.mu.Lock()
	delete(s.watchers, id)
	s.mu.Unlock()
}

func (s *Store) PublishSessions(_ context.Context, replicaID string, sessions []store.ClientSession, _ time.Duration) error {
	own := slices.Clone(sessions)
	for i := range own {
		own[i].ReplicaID = replicaID
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions = own
	return nil
}

func (s *Store) ListSessions(_ context.Context, namespace string) ([]store.ClientSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []store.ClientSession{}
	for _, c := range s.sessions {
		if c.Namespace == namespace {
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b store.ClientSession) int {
		if c := strings.Compare(a.ClientID, b.ClientID); c != 0 {
			return c
		}
		return strings.Compare(a.SessionID, b.SessionID)
	})
	return out, nil
}

func (s *Store) Ping(context.Context) error { return s.db.View(func(*bbolt.Tx) error { return nil }) }
func (s *Store) Close()                     { s.db.Close() }

func readRevision(ns *bbolt.Bucket) int64 {
	v := ns.Get(keyRevision)
	if v == nil {
		return 0
	}
	return int64(binary.BigEndian.Uint64(v))
}

func get(b *bbolt.Bucket, key string) (t toggle.Toggle, err error) {
	v := b.Get([]byte(key))
	if v == nil {
		return t, toggle.ErrNotFound
	}
	return t, json.Unmarshal(v, &t)
}

func put(b *bbolt.Bucket, t toggle.Toggle) error {
	// Sem SetEscapeHTML(false), "<" viraria "\u003c" dentro do valor do usuário.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(t); err != nil {
		return err
	}
	return b.Put([]byte(t.Key), buf.Bytes())
}

// now usa a mesma precisão do Postgres.
func now() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }
