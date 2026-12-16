package postgres

import (
	"log/slog"
	"os"
	"testing"

	"control-plane/internal/store/storetest"
)

func TestContract(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL não definido; use make test-postgres")
	}
	s, err := Open(t.Context(), url, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, err = s.pool.Exec(t.Context(), `TRUNCATE namespaces, toggles, client_sessions`)
	if err != nil {
		t.Fatal(err)
	}
	storetest.Run(t, s)
}
