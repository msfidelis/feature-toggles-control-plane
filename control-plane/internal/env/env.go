// Package env lê configuração de variáveis de ambiente com valores padrão.
package env

import (
	"fmt"
	"os"
	"time"
)

func String(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// Duration exige um valor positivo: zero ou negativo derrubaria os tickers.
func Duration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s: deve ser maior que zero, recebido %s", key, v)
	}
	return d, nil
}
