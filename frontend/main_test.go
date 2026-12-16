package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestHandler(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, r.Method+" "+r.URL.Path)
	}))
	target, _ := url.Parse(backend.URL)
	h := newHandler(target)
	call := func(method, path, origin string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, nil)
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if w := call("GET", "/", ""); w.Code != 200 || !strings.Contains(w.Body.String(), "<title>") {
		t.Fatalf("página = %d", w.Code)
	}
	if w := call("PUT", "/v1/namespaces/a/toggles/b", "http://example.com"); w.Body.String() != "PUT /v1/namespaces/a/toggles/b" {
		t.Fatalf("proxy = %d %s", w.Code, w.Body)
	}
	if w := call("POST", "/v1/namespaces", "http://outro-site.test"); w.Code != 403 {
		t.Fatalf("outra origem = %d", w.Code)
	}
	backend.Close()
	if w := call("GET", "/v1/namespaces", ""); w.Code != 502 || !strings.Contains(w.Body.String(), `"error"`) {
		t.Fatalf("control plane fora = %d %s", w.Code, w.Body)
	}
}
