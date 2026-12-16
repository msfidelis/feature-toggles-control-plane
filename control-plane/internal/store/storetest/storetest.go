// Package storetest contém o contrato que todo driver de store deve cumprir.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"control-plane/internal/store"
	"control-plane/internal/toggle"
)

func Run(t *testing.T, s store.Store) {
	ctx := t.Context()
	mk := func(ns, key string, typ toggle.Type, value string) toggle.Toggle {
		return toggle.Toggle{Namespace: ns, Key: key, Type: typ, Value: json.RawMessage(value)}
	}
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	is := func(t *testing.T, err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Fatalf("erro = %v, esperado %v", err, want)
		}
	}

	t.Run("ciclo de vida e revisões", func(t *testing.T) {
		snap, err := s.Snapshot(ctx, "life")
		must(t, err)
		if snap.Revision != 0 || len(snap.Toggles) != 0 {
			t.Fatalf("namespace inexistente = %+v", snap)
		}
		_, err = s.Update(ctx, mk("life", "a", toggle.Bool, "true"))
		is(t, err, toggle.ErrNotFound)
		is(t, s.Delete(ctx, "life", "a"), toggle.ErrNotFound)

		a, err := s.Create(ctx, mk("life", "a", toggle.Bool, "true"))
		must(t, err)
		if a.Revision != 1 || a.CreatedAt.IsZero() {
			t.Fatalf("criado = %+v; falhas anteriores não podem consumir revisão", a)
		}
		_, err = s.Create(ctx, mk("life", "a", toggle.Bool, "false"))
		is(t, err, toggle.ErrAlreadyExists)
		_, err = s.Update(ctx, mk("life", "a", toggle.String, `"x"`))
		is(t, err, toggle.ErrTypeMismatch)

		a, err = s.Update(ctx, mk("life", "a", toggle.Bool, "false"))
		must(t, err)
		got, err := s.Get(ctx, "life", "a")
		must(t, err)
		if a.Revision != 2 || string(got.Value) != "false" || got.Revision != 2 {
			t.Fatalf("atualizado = %+v, lido = %+v", a, got)
		}
		must(t, s.Delete(ctx, "life", "a"))
		snap, err = s.Snapshot(ctx, "life")
		must(t, err)
		if snap.Revision != 3 || len(snap.Toggles) != 0 {
			t.Fatalf("após remoção = %+v", snap)
		}
	})

	t.Run("preserva o texto do valor", func(t *testing.T) {
		const doc = `{"b":1,"a":"<\u0000>","n":1e400}`
		_, err := s.Create(ctx, mk("text", "doc", toggle.JSON, doc))
		must(t, err)
		got, err := s.Get(ctx, "text", "doc")
		must(t, err)
		if string(got.Value) != doc {
			t.Fatalf("valor = %s", got.Value)
		}
	})

	t.Run("escritas concorrentes não perdem revisões", func(t *testing.T) {
		const n = 20
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				if _, err := s.Create(ctx, mk("conc", fmt.Sprintf("k%d", i), toggle.Number, "1")); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		snap, err := s.Snapshot(ctx, "conc")
		must(t, err)
		if snap.Revision != n || len(snap.Toggles) != n {
			t.Fatalf("revisão %d com %d toggles", snap.Revision, len(snap.Toggles))
		}
	})

	t.Run("watch avisa o registro e cada alteração", func(t *testing.T) {
		watchCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		events := make(chan string, 100)
		go s.Watch(watchCtx, func(ns string) { events <- ns })
		expect := func(want string) {
			t.Helper()
			select {
			case got := <-events:
				if got != want {
					t.Fatalf("aviso = %q, esperado %q", got, want)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("aviso %q não chegou", want)
			}
		}
		expect("")
		_, err := s.Create(ctx, mk("watch", "a", toggle.Bool, "true"))
		must(t, err)
		expect("watch")
	})

	t.Run("sessões", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Microsecond)
		rev := int64(2)
		c := store.ClientSession{SessionID: "s1", Namespace: "sess", ClientID: "c1", SentRevision: 2, AckedRevision: 1,
			LastAckAt: &now, NackedRevision: &rev, NackError: "x", ConnectedAt: now}
		for range 2 { // publicar de novo substitui, não duplica
			must(t, s.PublishSessions(ctx, "r1", []store.ClientSession{c}, time.Minute))
		}
		list, err := s.ListSessions(ctx, "sess")
		must(t, err)
		if len(list) != 1 || list[0].ReplicaID != "r1" || *list[0].NackedRevision != 2 {
			t.Fatalf("sessões = %+v", list)
		}
		must(t, s.PublishSessions(ctx, "r1", nil, time.Minute))
		if list, _ = s.ListSessions(ctx, "sess"); len(list) != 0 {
			t.Fatalf("sessões após limpeza = %+v", list)
		}
	})

	t.Run("namespaces", func(t *testing.T) {
		must(t, s.CreateNamespace(ctx, "empty"))
		is(t, s.CreateNamespace(ctx, "empty"), toggle.ErrNamespaceExists)
		is(t, s.CreateNamespace(ctx, "conc"), toggle.ErrNamespaceExists)
		created, err := s.Create(ctx, mk("empty", "a", toggle.Bool, "true"))
		must(t, err)
		if created.Revision != 1 {
			t.Fatalf("primeira revisão = %d", created.Revision)
		}
		names, err := s.Namespaces(ctx)
		must(t, err)
		if len(names) != 5 || names[0] != "conc" {
			t.Fatalf("namespaces = %v", names)
		}
	})
}
