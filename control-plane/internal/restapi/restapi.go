// Package restapi expõe o cadastro de toggles e a visão de convergência.
package restapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"control-plane/internal/store"
	"control-plane/internal/toggle"
)

const maxBody = 128 << 10

type api struct {
	store store.Store
	log   *slog.Logger
}

func New(s store.Store, log *slog.Logger) http.Handler {
	a := &api{store: s, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", a.ready)
	mux.HandleFunc("GET /v1/namespaces", a.namespaces)
	mux.HandleFunc("POST /v1/namespaces", a.createNamespace)
	mux.HandleFunc("GET /v1/namespaces/{namespace}/toggles", a.list)
	mux.HandleFunc("POST /v1/namespaces/{namespace}/toggles", a.create)
	mux.HandleFunc("GET /v1/namespaces/{namespace}/toggles/{key}", a.get)
	mux.HandleFunc("PUT /v1/namespaces/{namespace}/toggles/{key}", a.update)
	mux.HandleFunc("DELETE /v1/namespaces/{namespace}/toggles/{key}", a.delete)
	mux.HandleFunc("GET /v1/namespaces/{namespace}/clients", a.clients)
	return mux
}

type payload struct {
	Key         string          `json:"key"`
	Type        toggle.Type     `json:"type"`
	Value       json.RawMessage `json:"value"`
	Description string          `json:"description"`
}

func (a *api) create(w http.ResponseWriter, r *http.Request) {
	a.write(w, r, http.StatusCreated, a.store.Create)
}

func (a *api) update(w http.ResponseWriter, r *http.Request) {
	a.write(w, r, http.StatusOK, a.store.Update)
}

func (a *api) write(w http.ResponseWriter, r *http.Request, code int,
	save func(context.Context, toggle.Toggle) (toggle.Toggle, error)) {
	var p payload
	if err := decode(w, r, &p); err != nil {
		a.fail(w, r, err)
		return
	}
	if key := r.PathValue("key"); key != "" {
		if p.Key != "" && p.Key != key {
			a.fail(w, r, fmt.Errorf("%w: key do corpo difere da URL", toggle.ErrInvalid))
			return
		}
		p.Key = key
	}
	t := toggle.Toggle{Namespace: r.PathValue("namespace"), Key: p.Key, Type: p.Type, Value: p.Value, Description: p.Description}
	if err := t.Normalize(); err != nil {
		a.fail(w, r, err)
		return
	}
	saved, err := save(r.Context(), t)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.reply(w, code, saved)
}

func (a *api) get(w http.ResponseWriter, r *http.Request) {
	t, err := a.store.Get(r.Context(), r.PathValue("namespace"), r.PathValue("key"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.reply(w, http.StatusOK, t)
}

func (a *api) delete(w http.ResponseWriter, r *http.Request) {
	namespace, key := r.PathValue("namespace"), r.PathValue("key")
	err := errors.Join(toggle.ValidateName("namespace", namespace), toggle.ValidateName("key", key))
	if err == nil {
		err = a.store.Delete(r.Context(), namespace, key)
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) list(w http.ResponseWriter, r *http.Request) {
	snap, err := a.store.Snapshot(r.Context(), r.PathValue("namespace"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.reply(w, http.StatusOK, snap)
}

func (a *api) namespaces(w http.ResponseWriter, r *http.Request) {
	names, err := a.store.Namespaces(r.Context())
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.reply(w, http.StatusOK, map[string]any{"namespaces": names})
}

func (a *api) createNamespace(w http.ResponseWriter, r *http.Request) {
	var p struct {
		Name string `json:"name"`
	}
	err := decode(w, r, &p)
	if err == nil {
		err = toggle.ValidateName("name", p.Name)
	}
	if err == nil {
		err = a.store.CreateNamespace(r.Context(), p.Name)
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.reply(w, http.StatusCreated, map[string]any{"name": p.Name, "revision": 0})
}

type clientView struct {
	Status string `json:"status"`
	store.ClientSession
}

func (a *api) clients(w http.ResponseWriter, r *http.Request) {
	namespace := r.PathValue("namespace")
	snap, err := a.store.Snapshot(r.Context(), namespace)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	sessions, err := a.store.ListSessions(r.Context(), namespace)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	views := make([]clientView, 0, len(sessions))
	for _, c := range sessions {
		views = append(views, clientView{Status: syncStatus(c, snap.Revision), ClientSession: c})
	}
	a.reply(w, http.StatusOK, map[string]any{"namespace": namespace, "revision": snap.Revision, "clients": views})
}

func syncStatus(c store.ClientSession, current int64) string {
	switch {
	case c.NackedRevision != nil:
		return "NACKED"
	case c.LastAckAt == nil:
		return "PENDING"
	case c.AckedRevision >= current:
		return "IN_SYNC"
	default:
		return "LAGGING"
	}
}

func (a *api) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.store.Ping(ctx); err != nil {
		a.log.Warn("readiness falhou", "error", err)
		a.reply(w, http.StatusServiceUnavailable, map[string]string{"error": "banco indisponível"})
		return
	}
	w.WriteHeader(http.StatusOK)
}

func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: corpo JSON: %v", toggle.ErrInvalid, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: conteúdo após o corpo JSON", toggle.ErrInvalid)
	}
	return nil
}

func (a *api) fail(w http.ResponseWriter, r *http.Request, err error) {
	code, msg := http.StatusInternalServerError, "erro interno"
	switch {
	case errors.Is(err, toggle.ErrInvalid):
		code, msg = http.StatusBadRequest, err.Error()
	case errors.Is(err, toggle.ErrNotFound):
		code, msg = http.StatusNotFound, err.Error()
	case errors.Is(err, toggle.ErrAlreadyExists), errors.Is(err, toggle.ErrTypeMismatch),
		errors.Is(err, toggle.ErrNamespaceExists):
		code, msg = http.StatusConflict, err.Error()
	default:
		a.log.Error("falha na requisição", "method", r.Method, "path", r.URL.Path, "error", err)
	}
	a.reply(w, code, map[string]string{"error": msg})
}

func (a *api) reply(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(body); err != nil {
		a.log.Debug("falha ao escrever resposta", "error", err)
	}
}
