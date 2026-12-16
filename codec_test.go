package snodra

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

type codecColor string

func (codecColor) EnumValues() []string { return []string{"RED", "GREEN"} }

type codecInner struct {
	N int32 `json:"n"`
}

type codecMessage struct {
	ID       int64             `json:"id"`
	Small    int32             `json:"small,omitempty"`
	Count    *int64            `json:"count"`
	Name     string            `json:"name,omitempty"`
	At       time.Time         `json:"at,omitzero"`
	Bytes    []byte            `json:"bytes,omitempty"`
	Color    codecColor        `json:"color,omitempty"`
	Ratio    float64           `json:"ratio,omitempty"`
	Inner    *codecInner       `json:"inner,omitempty"`
	Items    []int64           `json:"items,omitempty"`
	ByName   map[string]uint16 `json:"byName,omitempty"`
	Optional *string           `json:"optional,omitempty"`
}

func (codecMessage) MessageType() string { return "codec.Message" }

// B1: the default codec decodes every payload by the library authors' case table: nothing is
// coerced, a fraction is never truncated, and a whole float or exponent is read exactly.
func TestTheDefaultCodecDecodesByTheCaseTable(t *testing.T) {
	ok := func(payload string) codecMessage {
		t.Helper()
		var m codecMessage
		if err := JSON.Unmarshal([]byte(payload), &m); err != nil {
			t.Fatalf("%s: %v", payload, err)
		}
		return m
	}
	bad := func(payload string) {
		t.Helper()
		var m codecMessage
		if err := JSON.Unmarshal([]byte(payload), &m); err == nil {
			t.Errorf("%s accepted: %+v", payload, m)
		}
	}
	is(t, ok(`{"id":1}`).ID, int64(1))
	is(t, ok(`{"id":1.0}`).ID, int64(1))
	is(t, ok(`{"id":1e2}`).ID, int64(100))
	is(t, ok(`{"id":1.20e1}`).ID, int64(12))
	is(t, ok(`{"id":9223372036854775807}`).ID, int64(math.MaxInt64))
	is(t, ok(`{"id":9007199254740993.0}`).ID, int64(9007199254740993)) // exact, never through a float
	is(t, ok(`{"id":-9223372036854775808}`).ID, int64(math.MinInt64))
	for _, payload := range []string{
		`{"id":1.5}`, `{"id":1.5e0}`, `{"id":"3"}`, `{"id":true}`, `{"id":null}`, `{}`,
		`{"id":9223372036854775808}`, `{"id":-9223372036854775809}`, `{"id":1e20}`,
		`{"id":1,"small":2147483648}`, `{"id":1,"byName":{"a":65536}}`, `{"id":1,"byName":{"a":-1}}`,
		`{"id":1,"items":[1,1.5]}`, `{"id":1,"inner":{"n":"1"}}`, `{"id":1,"inner":{}}`,
		`{"id":1,"name":3}`, `null`, `[]`, `1`,
	} {
		bad(payload)
	}
	m := ok(`{"id":1,"small":2.0,"items":[1,2e0],"byName":{"a":3.0},"inner":{"n":4.00},"count":null}`)
	is(t, m.Small, int32(2))
	is(t, len(m.Items), 2)
	is(t, m.Items[1], int64(2))
	is(t, m.ByName["a"], uint16(3))
	is(t, m.Inner.N, int32(4))
	is(t, m.Count == nil, true)
	is(t, ok(`{"id":1,"count":5.0}`).Count != nil, true)
	// An undeclared field is ignored, a field in another letter case included: it is not the field.
	is(t, ok(`{"id":1,"ID":7,"Name":"x","unknown":{"a":[1]}}`).Name, "")
	is(t, ok(`{"id":1,"ID":7}`).ID, int64(1))
}

func TestTheDefaultCodecReadsTimestampsBytesEnumsAndFloatsByTheTable(t *testing.T) {
	read := func(payload string) (codecMessage, error) {
		var m codecMessage
		err := JSON.Unmarshal([]byte(payload), &m)
		return m, err
	}
	for _, good := range []string{
		`{"id":1,"at":"2026-10-28T14:03:22Z"}`, `{"id":1,"at":"2026-10-28T14:03:22.123456789Z"}`,
		`{"id":1,"at":"2026-10-28T14:03:22+02:00"}`, `{"id":1,"bytes":"AQIDBA=="}`, `{"id":1,"color":"RED"}`,
		`{"id":1,"ratio":1}`, `{"id":1,"ratio":1.5}`,
	} {
		if _, err := read(good); err != nil {
			t.Errorf("%s: %v", good, err)
		}
	}
	for _, payload := range []string{
		`{"id":1,"at":"2026-10-28T14:03:22.1234567891Z"}`, `{"id":1,"at":"2026-10-28 14:03:22Z"}`,
		`{"id":1,"at":"2026-10-28T14:03:22"}`, `{"id":1,"at":1761660202}`,
		`{"id":1,"bytes":"AQIDBA"}`, `{"id":1,"bytes":"AQID\nBA=="}`, `{"id":1,"bytes":"-_-_"}`, `{"id":1,"bytes":[1,2]}`,
		`{"id":1,"color":"red"}`, `{"id":1,"color":0}`,
		`{"id":1,"ratio":"NaN"}`, `{"id":1,"ratio":"Infinity"}`, `{"id":1,"ratio":NaN}`,
	} {
		if m, err := read(payload); err == nil {
			t.Errorf("%s accepted: %+v", payload, m)
		}
	}
}

func TestTheDefaultCodecWritesByTheTable(t *testing.T) {
	zone := time.FixedZone("x", 2*3600)
	for at, want := range map[time.Time]string{
		time.Date(2026, 10, 28, 16, 3, 22, 0, zone):           `"2026-10-28T14:03:22Z"`,
		time.Date(2026, 10, 28, 14, 3, 22, 120_000_000, zone): `"2026-10-28T12:03:22.120Z"`,
		time.Date(2026, 10, 28, 14, 3, 22, 1_000, time.UTC):   `"2026-10-28T14:03:22.000001Z"`,
		time.Date(2026, 10, 28, 14, 3, 22, 1, time.UTC):       `"2026-10-28T14:03:22.000000001Z"`,
	} {
		out, err := JSON.Marshal(codecMessage{ID: 1, At: at})
		if err != nil || !strings.Contains(string(out), `"at":`+want) {
			t.Errorf("%v: %s %v", at, out, err)
		}
	}
	out, err := JSON.Marshal(codecMessage{ID: 1e2, Bytes: []byte{1, 2, 3, 4}})
	if err != nil || !strings.Contains(string(out), `"id":100,`) || !strings.Contains(string(out), `"bytes":"AQIDBA=="`) {
		t.Errorf("%s %v", out, err)
	}
	for _, f := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if out, err := JSON.Marshal(codecMessage{ID: 1, Ratio: f}); err == nil {
			t.Errorf("%v written: %s", f, out)
		}
	}
}

// The handlers and the senders decode by the table too: a payload it refuses is INVALID_REQUEST.
func TestAnIntegerFieldWithAFractionIsInvalidRequest(t *testing.T) {
	_, err := decodeMessage[codecMessage](JSON, []byte(`{"id":1.5}`))
	var undecodable *decodeError
	if err == nil || !asError(err, &undecodable) {
		t.Fatalf("%v", err)
	}
}

func asError(err error, target any) bool { return errors.As(err, target) }

// An optional field (omitempty, omitzero) given null reads as absent, as a missing one does.
func TestAnOptionalFieldGivenNullIsAbsent(t *testing.T) {
	for _, payload := range []string{
		`{"id":1,"small":null}`, `{"id":1,"at":null}`, `{"id":1,"name":null}`, `{"id":1,"ratio":null}`,
		`{"id":1,"color":null,"bytes":null,"inner":null,"items":null,"byName":null}`,
	} {
		var m codecMessage
		if err := JSON.Unmarshal([]byte(payload), &m); err != nil {
			t.Errorf("%s: %v", payload, err)
		}
		if m.ID != 1 || m.Small != 0 || !m.At.IsZero() || m.Name != "" || m.Ratio != 0 {
			t.Errorf("%s: %+v", payload, m)
		}
	}
	var m codecMessage
	if err := JSON.Unmarshal([]byte(`{"id":null}`), &m); err == nil {
		t.Error("a required field given null was accepted")
	}
}

type codecNoted struct {
	At    time.Time            `json:"at"`
	Note  string               `json:"note"`
	Notes map[string]time.Time `json:"notes"`
	Keyed map[string]string    `json:"keyed"`
}

func (codecNoted) MessageType() string { return "codec.Noted" }

// Writing rewrites the timestamps by their place in the document: a string, or a map key, whose
// text equals a timestamp's is left as written.
func TestWritingRewritesOnlyTheTimestamps(t *testing.T) {
	zone := time.FixedZone("x", 2*3600)
	at := time.Date(2026, 10, 28, 16, 3, 22, 0, zone)
	text := "2026-10-28T16:03:22+02:00"
	out, err := JSON.Marshal(codecNoted{At: at, Note: text,
		Notes: map[string]time.Time{text: at}, Keyed: map[string]string{text: text}})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"at":"2026-10-28T14:03:22Z","note":"` + text + `","notes":{"` + text + `":"2026-10-28T14:03:22Z"},"keyed":{"` + text + `":"` + text + `"}}`
	is(t, string(out), want)
}

// A fraction is written with a dot: a comma, which time.Parse takes, is refused, whatever its
// length.
func TestATimestampWithACommaIsRefused(t *testing.T) {
	for _, payload := range []string{
		`{"id":1,"at":"2026-10-28T14:03:22,123Z"}`, `{"id":1,"at":"2026-10-28T14:03:22,1234567891Z"}`,
	} {
		var m codecMessage
		if err := JSON.Unmarshal([]byte(payload), &m); err == nil {
			t.Errorf("%s accepted: %v", payload, m.At)
		}
	}
}

type codecListed struct {
	Items []string          `json:"items"`
	Tags  map[string]string `json:"tags"`
	Any   any               `json:"any"`
}

func (codecListed) MessageType() string { return "codec.Listed" }

// The codec and the generated schema agree: a slice, map or interface field without omitempty
// is required (the schema lists it), so a missing one is a failure; null still reads as empty,
// as encoding/json writes a nil slice or map.
func TestASliceOrMapFieldIsRequiredAsTheSchemaSays(t *testing.T) {
	var m codecListed
	if err := JSON.Unmarshal([]byte(`{"items":null,"tags":null,"any":null}`), &m); err != nil {
		t.Fatal(err)
	}
	for _, payload := range []string{`{"tags":{},"any":1}`, `{"items":[],"any":1}`, `{"items":[],"tags":{}}`} {
		if err := JSON.Unmarshal([]byte(payload), &m); err == nil {
			t.Errorf("%s accepted", payload)
		}
	}
	doc, err := payloadDocument[codecListed]()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(doc.schema), `"required":["any","items","tags"]`) {
		t.Fatalf("schema: %s", doc.schema)
	}
}
