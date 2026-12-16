package toggle

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestNormalize(t *testing.T) {
	for _, tc := range []struct {
		typ   Type
		value string
		ok    bool
	}{
		{Bool, "true", true}, {Bool, `"true"`, false}, {Bool, "null", false},
		{String, `"x"`, true}, {String, "1", false},
		{Number, "1.5", true}, {Number, "1e999", false},
		{JSON, `{"a": [1]}`, true}, {JSON, "null", true}, {JSON, "", false},
		{"outro", "1", false},
	} {
		tg := Toggle{Namespace: "ns", Key: "k", Type: tc.typ, Value: json.RawMessage(tc.value)}
		err := tg.Normalize()
		if (err == nil) != tc.ok || (err != nil && !errors.Is(err, ErrInvalid)) {
			t.Errorf("%s %s: err = %v", tc.typ, tc.value, err)
		}
	}
	if err := (&Toggle{Namespace: "a/b", Key: "k", Type: Bool, Value: json.RawMessage("true")}).Normalize(); err == nil {
		t.Error("namespace inválido aceito")
	}
}
