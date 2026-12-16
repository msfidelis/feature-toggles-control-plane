// Package toggle contém o modelo de domínio das feature-toggles.
package toggle

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrNotFound      = errors.New("toggle não encontrado")
	ErrAlreadyExists = errors.New("toggle já existe")
	ErrTypeMismatch  = errors.New("o tipo de um toggle é imutável")
	ErrInvalid       = errors.New("entrada inválida")

	ErrNamespaceExists = errors.New("namespace já existe")
)

type Type string

const (
	Bool   Type = "bool"
	String Type = "string"
	Number Type = "number"
	JSON   Type = "json"
)

const (
	maxValueBytes       = 64 << 10
	maxDescriptionBytes = 1 << 10
)

type Toggle struct {
	Namespace   string          `json:"namespace"`
	Key         string          `json:"key"`
	Type        Type            `json:"type"`
	Value       json.RawMessage `json:"value"`
	Description string          `json:"description"`
	// Revision é a revisão do namespace na última alteração deste toggle.
	Revision  int64     `json:"revision"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Snapshot é o estado completo e consistente de um namespace em uma revisão.
// É compartilhado entre sessões e não deve ser modificado após criado.
type Snapshot struct {
	Namespace string   `json:"namespace"`
	Revision  int64    `json:"revision"`
	Toggles   []Toggle `json:"toggles"`
}

var nameRE = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9._-]{0,126}[A-Za-z0-9])?$`)

// ValidateName vale para namespaces, chaves e identificadores de clientes.
func ValidateName(field, v string) error {
	if !nameRE.MatchString(v) {
		return fmt.Errorf("%w: %s deve ter de 1 a 128 caracteres [A-Za-z0-9._-], começando e terminando com alfanumérico", ErrInvalid, field)
	}
	return nil
}

// Normalize valida o toggle e compacta o valor.
func (t *Toggle) Normalize() error {
	if err := ValidateName("namespace", t.Namespace); err != nil {
		return err
	}
	if err := ValidateName("key", t.Key); err != nil {
		return err
	}
	if len(t.Description) > maxDescriptionBytes || strings.ContainsRune(t.Description, 0) {
		return fmt.Errorf("%w: description excede %d bytes ou contém caractere nulo", ErrInvalid, maxDescriptionBytes)
	}
	if len(t.Value) == 0 {
		return fmt.Errorf("%w: value é obrigatório", ErrInvalid)
	}
	if len(t.Value) > maxValueBytes || !utf8.Valid(t.Value) {
		return fmt.Errorf("%w: value excede %d bytes ou não é UTF-8", ErrInvalid, maxValueBytes)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, t.Value); err != nil {
		return fmt.Errorf("%w: value não é JSON: %v", ErrInvalid, err)
	}
	t.Value = buf.Bytes()
	_, err := t.Decode()
	return err
}

// Decode converte o valor para bool, string, float64 ou, no tipo JSON,
// json.RawMessage.
func (t Toggle) Decode() (any, error) {
	var (
		v   any
		err error
	)
	// Unmarshal aceita null em qualquer tipo; só JSON pode ser nulo.
	if t.Type != JSON && string(t.Value) == "null" {
		return nil, fmt.Errorf("%w: value nulo só é aceito no tipo json", ErrInvalid)
	}
	switch t.Type {
	case Bool:
		var b bool
		err = json.Unmarshal(t.Value, &b)
		v = b
	case String:
		var s string
		err = json.Unmarshal(t.Value, &s)
		v = s
	case Number:
		var f float64
		err = json.Unmarshal(t.Value, &f)
		v = f
	case JSON:
		v = t.Value
	default:
		return nil, fmt.Errorf("%w: type deve ser bool, string, number ou json", ErrInvalid)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: value não corresponde ao tipo %s", ErrInvalid, t.Type)
	}
	return v, nil
}

// Diff calcula o que muda de old para new.
func Diff(old, new *Snapshot) (upserted []Toggle, removed []string) {
	prev := make(map[string]int64, len(old.Toggles))
	for _, t := range old.Toggles {
		prev[t.Key] = t.Revision
	}
	for _, t := range new.Toggles {
		if rev, ok := prev[t.Key]; !ok || rev != t.Revision {
			upserted = append(upserted, t)
		}
		delete(prev, t.Key)
	}
	for _, t := range old.Toggles {
		if _, ok := prev[t.Key]; ok {
			removed = append(removed, t.Key)
		}
	}
	return upserted, removed
}
