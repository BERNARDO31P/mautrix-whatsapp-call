package strictjson

import (
	"bytes"
	"testing"
)

func TestRejectsEquivalentDuplicateNamesAndInvalidUTF8WithoutEcho(t *testing.T) {
	for _, raw := range [][]byte{
		[]byte(`{"key": {"secret": "synthetic", "sec\u0072et": "secondary"}}`),
		[]byte(`[{"id":1,"id":2}]`),
		{'[', '"', 0xff, '"', ']'},
		[]byte("{} {}"),
		append(append(bytes.Repeat([]byte("["), 130), '1'), bytes.Repeat([]byte("]"), 130)...),
	} {
		var target any
		err := Decode(raw, &target, false)
		if err == nil || err.Error() != ErrInvalid.Error() {
			t.Fatal("ambiguous input was accepted or echoed")
		}
	}
}

func TestSchemaRejectsUnknownFieldsOnlyWhenRequested(t *testing.T) {
	type record struct {
		One string `json:"one"`
	}
	var r record
	input := []byte(`{"one":"value","other":[null, {"inner":true}]}`)
	if err := Decode(input, &r, true); err == nil {
		t.Fatal("unknown field accepted")
	}
	if err := Decode(input, &r, false); err != nil || r.One != "value" {
		t.Fatalf("valid source compatibility lost: %v", err)
	}
}

func TestKnownSchemaFieldSpellingIsExactButMatrixIDMapIsNotFolded(t *testing.T) {
	type member struct {
		Guest bool `json:"is_guest"`
	}
	type response struct {
		Devices map[string]member `json:"devices"`
	}
	var r response
	valid := []byte(`{"devices":{"PHONE":{"is_guest":false},"phone":{"is_guest":true}},"unknown":true}`)
	if err := Decode(valid, &r, false); err != nil || len(r.Devices) != 2 || !r.Devices["phone"].Guest {
		t.Fatalf("exact map keys lost: %+v %v", r, err)
	}
	for _, invalid := range []string{
		`{"DEVICES":{"PHONE":{"is_guest":false}}}`,
		`{"devices":{"PHONE":{"IS_GUEST":true}}}`,
		`{"devices":{"PHONE":{"is_guest":true,"IS_GUEST":false}}}`,
	} {
		if err := Decode([]byte(invalid), &r, false); err == nil {
			t.Fatal("noncanonical field accepted")
		}
	}
}
