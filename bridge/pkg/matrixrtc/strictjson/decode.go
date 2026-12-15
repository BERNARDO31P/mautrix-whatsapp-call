// Package strictjson rejects ambiguous JSON object names while remaining
// compatible with the calling bridge's Go 1.26 language level.
package strictjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"unicode/utf8"
)

var ErrInvalid = errors.New("invalid or ambiguous JSON")

const maxDepth = 128

// Decode rejects duplicate names, invalid UTF-8, excess nesting and trailing
// values before decoding into the requested schema. It does not echo input in
// its errors: Matrix token and media key documents can carry secrets.
func Decode(raw []byte, destination any, rejectUnknown bool) error {
	if !utf8.Valid(raw) {
		return ErrInvalid
	}
	scan := json.NewDecoder(bytes.NewReader(raw))
	scan.UseNumber()
	if !check(scan, 0, reflect.TypeOf(destination)) {
		return ErrInvalid
	}
	if _, err := scan.Token(); err != io.EOF {
		return ErrInvalid
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if rejectUnknown {
		dec.DisallowUnknownFields()
	}
	if dec.Decode(destination) != nil {
		return ErrInvalid
	}
	return nil
}

// Encoding/json v1 case-folds field matches for structs. Protocol keys
// are exact. Preserve case for Matrix IDs inside maps, but do not accept
// alternate spellings of a declared struct field.
func field(t reflect.Type, key string) (reflect.Type, bool) {
	if t == nil {
		return nil, true
	}
	if t.Kind() == reflect.Map {
		return t.Elem(), true
	}
	if t.Kind() != reflect.Struct {
		return nil, true
	}
	folded := false
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() || f.Anonymous {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		if name == key {
			return f.Type, true
		}
		if strings.EqualFold(name, key) {
			folded = true
		}
	}
	return nil, !folded
}

func element(t reflect.Type) reflect.Type {
	if t == nil {
		return nil
	}
	if k := t.Kind(); k == reflect.Array || k == reflect.Slice {
		return t.Elem()
	}
	return nil
}

func check(d *json.Decoder, depth int, schema reflect.Type) bool {
	for schema != nil && schema.Kind() == reflect.Pointer {
		schema = schema.Elem()
	}
	if depth > maxDepth {
		return false
	}
	t, err := d.Token()
	if err != nil {
		return false
	}
	switch t {
	case json.Delim('{'):
		names := map[string]bool{}
		for d.More() {
			key, err := d.Token()
			name, ok := key.(string)
			if err != nil || !ok || names[name] {
				return false
			}
			names[name] = true
			child, exact := field(schema, name)
			if !exact || !check(d, depth+1, child) {
				return false
			}
		}
		end, err := d.Token()
		return err == nil && end == json.Delim('}')
	case json.Delim('['):
		for d.More() {
			if !check(d, depth+1, element(schema)) {
				return false
			}
		}
		end, err := d.Token()
		return err == nil && end == json.Delim(']')
	case json.Delim('}'), json.Delim(']'):
		return false
	default:
		return true
	}
}
