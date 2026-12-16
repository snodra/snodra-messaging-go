package snodra

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"time"
)

// The default codec reads and writes by the library authors' case table
// (https://snodra.damoreira.com/docs/library-authors/messages/#decoding-a-field), driven by the Go
// type the payload decodes into or is written from:
//
//   - nothing is coerced: an integer field takes only a JSON number whose value is whole and in
//     the field's range (1.0 and 1e2 are whole, read exactly, never through a float), a string
//     field only a string, a boolean only true or false;
//   - a required field (not a pointer, not omitempty or omitzero) that is missing or null, and a
//     whole payload that is null, are decoding failures; an optional field (a pointer,
//     omitempty, omitzero) given null reads as absent, as a missing one does. Required is what the
//     generated schema says: a slice, map or interface field without omitempty is required too,
//     and its null reads as empty (encoding/json writes a nil one as null);
//   - a field the type does not declare is ignored, also one that differs from a declared name in
//     letter case only (encoding/json alone would take it);
//   - a timestamp (time.Time) is RFC 3339 with a zone or an offset and at most 9 fraction digits
//     after a dot (a comma is refused), written in UTC with Z and 0, 3, 6 or 9 fraction digits;
//   - bytes are standard base64 with padding, a string; an enum (a string type with
//     [EnumValuer]) only one of its values;
//   - a NaN or an infinity is an encoding failure (encoding/json refuses it).
//
// A type with its own json.Unmarshaler or json.Marshaler (and what it contains) is left to it.

// strictDecode decodes data into target (a pointer) by the table.
func strictDecode(data []byte, target any) error {
	tree, err := parseNumbers(data)
	if err != nil {
		return err
	}
	if tree == nil {
		return errors.New("the payload is null")
	}
	t := reflect.TypeOf(target)
	if t == nil || t.Kind() != reflect.Pointer {
		return json.Unmarshal(data, target)
	}
	checked, err := (&tableWalker{}).read(tree, t.Elem(), "")
	if err != nil {
		return err
	}
	normalized, err := json.Marshal(checked)
	if err != nil {
		return err
	}
	return json.Unmarshal(normalized, target)
}

// strictEncode writes v by the table: encoding/json, then every timestamp in UTC with Z and 0,
// 3, 6 or 9 fraction digits.
func strictEncode(v any) ([]byte, error) {
	out, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	t := reflect.TypeOf(v)
	if t == nil || !hasTime(t, map[reflect.Type]bool{}) {
		return out, nil
	}
	// Only the timestamps change, by their place in the document: the document is read with its
	// keys in order, each timestamp the type reaches is rewritten, and the document is written
	// again as encoding/json wrote it otherwise.
	tree, err := parseOrdered(out)
	if err != nil {
		return nil, err
	}
	rewritten, err := rewriteTimes(tree, t)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := writeOrdered(&buf, rewritten); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// parseNumbers reads one JSON value with its numbers as written.
func parseNumbers(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err == nil {
		return nil, errors.New("unexpected content after the JSON value")
	}
	return tree, nil
}

// hasTime reports whether a value of t may hold a time.Time.
func hasTime(t reflect.Type, seen map[reflect.Type]bool) bool {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == timeType {
		return true
	}
	if seen[t] || ownsJSON(t) {
		return false
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Slice, reflect.Array, reflect.Map:
		return hasTime(t.Elem(), seen)
	case reflect.Interface:
		return false
	case reflect.Struct:
		for _, f := range structFields(t) {
			if hasTime(f.typ, seen) {
				return true
			}
		}
	}
	return false
}

// ownsJSON is a type whose wire form its own methods decide (time.Time aside).
func ownsJSON(t reflect.Type) bool {
	if t == timeType {
		return false
	}
	p := reflect.PointerTo(t)
	unmarshaler := reflect.TypeFor[json.Unmarshaler]()
	return t.Implements(jsonMarshalerType) || p.Implements(jsonMarshalerType) ||
		t.Implements(unmarshaler) || p.Implements(unmarshaler) ||
		t.Implements(textMarshalerType) || p.Implements(textMarshalerType)
}

// tableWalker checks a JSON tree being decoded against a Go type.
type tableWalker struct {
	depth int
}

func (w *tableWalker) fail(path, format string, args ...any) error {
	where := "the payload"
	if path != "" {
		where = "field '" + path + "'"
	}
	return fmt.Errorf("%s %s", where, fmt.Sprintf(format, args...))
}

// read is value checked against t: a normalized copy (whole numbers as integer text, undeclared
// keys dropped).
func (w *tableWalker) read(value any, t reflect.Type, path string) (any, error) {
	if w.depth++; w.depth > 10_000 {
		return nil, w.fail(path, "is nested too deeply")
	}
	defer func() { w.depth-- }()
	nullable := false
	for t.Kind() == reflect.Pointer {
		t, nullable = t.Elem(), true
	}
	if value == nil {
		if nullable || nilable(t) {
			return nil, nil
		}
		return nil, w.fail(path, "is null")
	}
	switch {
	case t == timeType:
		return w.timestamp(value, path)
	case t == rawMessageType || t == numberType || ownsJSON(t):
		return value, nil
	}
	switch t.Kind() {
	case reflect.Interface:
		return value, nil
	case reflect.Bool:
		if _, ok := value.(bool); !ok {
			return nil, w.fail(path, "is %s, not a boolean", kindOf(value))
		}
		return value, nil
	case reflect.String:
		s, ok := value.(string)
		if !ok {
			return nil, w.fail(path, "is %s, not a string", kindOf(value))
		}
		if values, isEnum := enumValues(t); isEnum {
			for _, allowed := range values {
				if s == allowed {
					return value, nil
				}
			}
			return nil, w.fail(path, "is %q, not one of %v", s, values)
		}
		return value, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return w.integer(value, t, path)
	case reflect.Float32, reflect.Float64:
		if _, ok := value.(json.Number); !ok {
			return nil, w.fail(path, "is %s, not a number", kindOf(value))
		}
		return value, nil
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 && !ownsJSON(t.Elem()) {
			return w.bytes(value, path)
		}
		return w.array(value, t, path)
	case reflect.Array:
		return w.array(value, t, path)
	case reflect.Map:
		object, ok := value.(map[string]any)
		if !ok {
			return nil, w.fail(path, "is %s, not an object", kindOf(value))
		}
		out := make(map[string]any, len(object))
		for k, v := range object {
			checked, err := w.read(v, t.Elem(), joinPath(path, k))
			if err != nil {
				return nil, err
			}
			out[k] = checked
		}
		return out, nil
	case reflect.Struct:
		return w.object(value, t, path)
	}
	return value, nil
}

// nilable is a type whose null encoding/json reads as its empty value (a slice, a map, an
// interface): such a field is optional by nature.
func nilable(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Slice, reflect.Map, reflect.Interface:
		return true
	}
	return t == rawMessageType
}

func (w *tableWalker) object(value any, t reflect.Type, path string) (any, error) {
	object, ok := value.(map[string]any)
	if !ok {
		return nil, w.fail(path, "is %s, not an object", kindOf(value))
	}
	out := make(map[string]any, len(object))
	for _, f := range structFields(t) {
		v, present := object[f.name]
		if !present {
			if !f.optional && !f.viaPointer && f.typ.Kind() != reflect.Pointer {
				return nil, w.fail(joinPath(path, f.name), "is missing")
			}
			continue
		}
		if v == nil && (f.optional || f.viaPointer) {
			continue // an optional field given null is absent
		}
		if f.quoted {
			out[f.name] = v // the ",string" option: encoding/json reads the text itself
			continue
		}
		checked, err := w.read(v, f.typ, joinPath(path, f.name))
		if err != nil {
			return nil, err
		}
		out[f.name] = checked
	}
	return out, nil
}

func (w *tableWalker) array(value any, t reflect.Type, path string) (any, error) {
	list, ok := value.([]any)
	if !ok {
		return nil, w.fail(path, "is %s, not an array", kindOf(value))
	}
	out := make([]any, len(list))
	for i, v := range list {
		checked, err := w.read(v, t.Elem(), fmt.Sprintf("%s[%d]", path, i))
		if err != nil {
			return nil, err
		}
		out[i] = checked
	}
	return out, nil
}

// integer is a whole JSON number in t's range, as integer text: 1.0 and 1e2 are whole and are
// read exactly; a fraction, a string or a value beyond the range is a failure.
func (w *tableWalker) integer(value any, t reflect.Type, path string) (any, error) {
	number, ok := value.(json.Number)
	if !ok {
		return nil, w.fail(path, "is %s, not an integer", kindOf(value))
	}
	text := string(number)
	whole, ok := wholeNumber(text)
	if !ok {
		return nil, w.fail(path, "is %s, not a whole number", text)
	}
	lo, hi := integerRange(t)
	if whole.Cmp(lo) < 0 || whole.Cmp(hi) > 0 {
		return nil, w.fail(path, "is %s, outside the range of %v", text, t)
	}
	return json.Number(whole.String()), nil
}

// wholeNumber is the exact value of a JSON number when it is whole; a number of more than 40
// integer digits is refused before it is expanded.
func wholeNumber(text string) (*big.Int, bool) {
	mantissa, exponent := text, 0
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		mantissa = text[:i]
		if _, err := fmt.Sscan(text[i+1:], &exponent); err != nil {
			return nil, false
		}
	}
	negative := strings.HasPrefix(mantissa, "-")
	mantissa = strings.TrimPrefix(mantissa, "-")
	intPart, frac, _ := strings.Cut(mantissa, ".")
	digits := intPart + frac
	exponent -= len(frac)
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		return new(big.Int), true
	}
	for exponent < 0 && strings.HasSuffix(digits, "0") {
		digits, exponent = digits[:len(digits)-1], exponent+1
	}
	if exponent < 0 || len(digits)+exponent > 40 {
		return nil, false
	}
	digits += strings.Repeat("0", exponent)
	n, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		return nil, false
	}
	if negative {
		n.Neg(n)
	}
	return n, true
}

// integerRange is the inclusive range of the integer kind t.
func integerRange(t reflect.Type) (lo, hi *big.Int) {
	bits := uint(t.Bits())
	one := big.NewInt(1)
	switch t.Kind() {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return new(big.Int), new(big.Int).Sub(new(big.Int).Lsh(one, bits), one)
	}
	hi = new(big.Int).Sub(new(big.Int).Lsh(one, bits-1), one)
	lo = new(big.Int).Neg(new(big.Int).Lsh(one, bits-1))
	return lo, hi
}

// timestamp is a JSON string read as RFC 3339 with a zone or an offset and at most 9 fraction
// digits after a dot.
func (w *tableWalker) timestamp(value any, path string) (any, error) {
	s, ok := value.(string)
	if !ok {
		return nil, w.fail(path, "is %s, not a timestamp string", kindOf(value))
	}
	_, err := time.Parse(time.RFC3339Nano, s)
	if err == nil && strings.ContainsRune(s, ',') {
		err = errors.New("a comma before the fraction")
	}
	if err != nil {
		return nil, w.fail(path, "is %q, not an RFC 3339 timestamp with a zone or an offset", s)
	}
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		digits := 0
		for i := dot + 1; i < len(s) && s[i] >= '0' && s[i] <= '9'; i++ {
			digits++
		}
		if digits > 9 {
			return nil, w.fail(path, "is %q, with more than 9 fraction digits", s)
		}
	}
	return value, nil
}

// timestampText is at in UTC with Z and its fraction in groups of three digits: none for a whole
// second, else 3, 6 or 9 digits.
func timestampText(at time.Time) string {
	at = at.UTC()
	nanos := at.Nanosecond()
	switch {
	case nanos == 0:
		return at.Format("2006-01-02T15:04:05Z")
	case nanos%1_000_000 == 0:
		return at.Format("2006-01-02T15:04:05.000Z")
	case nanos%1_000 == 0:
		return at.Format("2006-01-02T15:04:05.000000Z")
	}
	return at.Format("2006-01-02T15:04:05.000000000Z")
}

// bytes is standard base64 with its padding, a string.
func (w *tableWalker) bytes(value any, path string) (any, error) {
	s, ok := value.(string)
	if !ok {
		return nil, w.fail(path, "is %s, not a base64 string", kindOf(value))
	}
	if _, err := base64.StdEncoding.Strict().DecodeString(s); err != nil || strings.ContainsAny(s, "\r\n") {
		return nil, w.fail(path, "is not standard base64 with padding")
	}
	return value, nil
}

// enumValues is the values of t when it is an enum.
func enumValues(t reflect.Type) ([]string, bool) {
	if !reflect.PointerTo(t).Implements(enumValuerType) {
		return nil, false
	}
	var values []string
	var isEnum bool
	if err := safely(t, "EnumValues", func() error {
		var e EnumValuer
		if e, isEnum = newInstance(t).(EnumValuer); isEnum {
			values = e.EnumValues()
		}
		return nil
	}); err != nil {
		return nil, false
	}
	return values, isEnum
}

func joinPath(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

func kindOf(value any) string {
	switch value.(type) {
	case nil:
		return "null"
	case bool:
		return "a boolean"
	case string:
		return "a string"
	case json.Number:
		return "a number"
	case []any:
		return "an array"
	case map[string]any:
		return "an object"
	}
	return fmt.Sprintf("%T", value)
}

// orderedObject is a JSON object with its keys in the order they were written.
type orderedObject struct {
	keys   []string
	values []any
}

// parseOrdered reads one JSON value with its numbers as written and its objects' keys in order.
func parseOrdered(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return readOrdered(dec)
}

func readOrdered(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, nil
	}
	switch delim {
	case '{':
		object := &orderedObject{}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return nil, err
			}
			value, err := readOrdered(dec)
			if err != nil {
				return nil, err
			}
			object.keys = append(object.keys, key.(string))
			object.values = append(object.values, value)
		}
		_, err := dec.Token()
		return object, err
	default:
		list := []any{}
		for dec.More() {
			value, err := readOrdered(dec)
			if err != nil {
				return nil, err
			}
			list = append(list, value)
		}
		_, err := dec.Token()
		return list, err
	}
}

// rewriteTimes is value with every timestamp of type t rewritten by the table (UTC, Z, 0, 3, 6 or
// 9 fraction digits); nothing else changes, map keys included.
func rewriteTimes(value any, t reflect.Type) (any, error) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if value == nil {
		return nil, nil
	}
	if t == timeType {
		text, ok := value.(string)
		if !ok {
			return value, nil
		}
		at, err := time.Parse(time.RFC3339Nano, text)
		if err != nil {
			return value, nil
		}
		return timestampText(at), nil
	}
	if ownsJSON(t) {
		return value, nil
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Array:
		list, ok := value.([]any)
		if !ok {
			return value, nil
		}
		for i, item := range list {
			rewritten, err := rewriteTimes(item, t.Elem())
			if err != nil {
				return nil, err
			}
			list[i] = rewritten
		}
		return list, nil
	case reflect.Map:
		object, ok := value.(*orderedObject)
		if !ok {
			return value, nil
		}
		for i, item := range object.values {
			rewritten, err := rewriteTimes(item, t.Elem())
			if err != nil {
				return nil, err
			}
			object.values[i] = rewritten
		}
		return object, nil
	case reflect.Struct:
		object, ok := value.(*orderedObject)
		if !ok {
			return value, nil
		}
		fields := map[string]reflect.Type{}
		for _, f := range structFields(t) {
			if !f.quoted {
				fields[f.name] = f.typ
			}
		}
		for i, key := range object.keys {
			if ft, ok := fields[key]; ok {
				rewritten, err := rewriteTimes(object.values[i], ft)
				if err != nil {
					return nil, err
				}
				object.values[i] = rewritten
			}
		}
		return object, nil
	}
	return value, nil
}

// writeOrdered writes a tree of parseOrdered as compact JSON, strings escaped as encoding/json
// escapes them.
func writeOrdered(out *bytes.Buffer, value any) error {
	switch v := value.(type) {
	case *orderedObject:
		out.WriteByte('{')
		for i, key := range v.keys {
			if i > 0 {
				out.WriteByte(',')
			}
			if err := writeOrdered(out, key); err != nil {
				return err
			}
			out.WriteByte(':')
			if err := writeOrdered(out, v.values[i]); err != nil {
				return err
			}
		}
		out.WriteByte('}')
	case []any:
		out.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				out.WriteByte(',')
			}
			if err := writeOrdered(out, item); err != nil {
				return err
			}
		}
		out.WriteByte(']')
	case json.Number:
		out.WriteString(string(v))
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return err
		}
		out.Write(encoded)
	}
	return nil
}
