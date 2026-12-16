// Command frontend serve a interface de gestão e repassa /v1 ao control plane.
// Com tudo na mesma origem, o control plane não precisa habilitar CORS.
package main

import (
	"cmp"
	"embed"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"time"
)

//go:embed static
var static embed.FS

func newHandler(controlPlane *url.URL) http.Handler {
	files, err := fs.Sub(static, "static")
	if err != nil {
		panic(err) // o diretório é embutido na compilação
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(controlPlane) },
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			slog.Error("control plane inacessível", "path", r.URL.Path, "error", err)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			w.Write([]byte(`{"error":"control plane inacessível"}`))
		},
	}
	mux := http.NewServeMux()
	// Sem autenticação, outro site aberto no navegador poderia gravar toggles.
	mux.Handle("/v1/", http.NewCrossOriginProtection().Handler(proxy))
	mux.Handle("/", http.FileServerFS(files))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

func main() {
	target, err := url.Parse(cmp.Or(os.Getenv("CONTROL_PLANE_URL"), "http://localhost:8080"))
	if err != nil || target.Host == "" {
		slog.Error("CONTROL_PLANE_URL inválida", "error", err)
		os.Exit(1)
	}
	addr := cmp.Or(os.Getenv("HTTP_ADDR"), ":3000")
	srv := &http.Server{Addr: addr, Handler: newHandler(target), ReadHeaderTimeout: 5 * time.Second}
	slog.Info("frontend pronto", "addr", addr, "control_plane", target.String())
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("frontend encerrado", "error", err)
		os.Exit(1)
	}
}
