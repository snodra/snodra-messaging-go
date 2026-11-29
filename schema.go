package snodra

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Versioned is the optional method of a message type that declares its version, a positive
// integer: the version is a promise about the type's JSON Schema, so a changed schema needs a
// new version. A type without the method is version 1; a version of 0 is a registration error.
// See https://snodra.damoreira.com/docs/library-authors/contracts/.
type Versioned interface{ MessageVersion() uint32 }

// SchemaOverride is the optional method of a type that replaces the generated JSON Schema with a
// checked-in one, for example for a recursive type or a custom wire format. JSONSchema returns
// the whole document, which is sent exactly as written: a UTF-8 JSON object of at most 64 KiB,
// nested at most 100 levels, without duplicate keys. The method may be on a message type, which
// overrides its own document, or on the reply or item type of a handler. Only those apply: a
// JSONSchema on the type of a nested field or element is not used, because the schema of a
// type that is generated is generated whole. An override is never ignored: a reply type with
// JSONSchema on a request that has [ResponseSchemaOverride] is a registration error, and so is
// JSONSchema on the initial or update type of a subscription query, whose response is one
// document: describe that with [ResponseSchemaOverride] and leave the types without it.
// See https://snodra.damoreira.com/docs/library-authors/contracts/.
type SchemaOverride interface{ JSONSchema() []byte }

// ResponseSchemaOverride is the optional method of a request type that replaces the generated
// JSON Schema of the whole response with a checked-in one. It applies to every request whose
// response document is titled "<request type>.Response": a reply without content ([Empty]), a
// reply type that is not a [Message] (a list, a plain structure), and the initial and update
// pair of a subscription query. A reply type that is a [Message] is described by its own
// [SchemaOverride], and a request that has this method with such a reply type is a registration
// error. ResponseJSONSchema returns the whole document, validated and sent as written like any
// override.
//
// It belongs on a handled command or query type only. On an event type, a reply or stream item
// type, or the initial or update type of a subscription it would never be read, so registering
// a handler with such a type is an error. A type the instance only sends is not checked: its
// method is ignored.
// See https://snodra.damoreira.com/docs/library-authors/contracts/.
type ResponseSchemaOverride interface{ ResponseJSONSchema() []byte }

// EnumValuer is the optional method of a string type that lists the values the type may hold, in
// declaration order, each once. The generated JSON Schema of a field of that type is a string
// enum. A type that is not a string type cannot have it, and a map cannot be keyed by such a
// type.
// See https://snodra.damoreira.com/docs/library-authors/contracts/.
type EnumValuer interface{ EnumValues() []string }

const (
	schemaDialect  = "https://json-schema.org/draft/2020-12/schema"
	maxSchemaBytes = 64 * 1024
	maxSchemaDepth = 100
	overrideHint   = "JSONSchema() on the message type"
	responseHint   = "ResponseJSONSchema() on the request type"
)

// document is one side of a contract: the version, the JSON Schema (canonical when generated,
// as written when overridden) and whether it came from an override.
type document struct {
	version  uint32
	schema   []byte
	override bool
}

var (
	// Go cannot see that "type D time.Duration" came from a Duration, so only time.Duration itself
	// (and so every container of it) is refused; a named type over it takes the integer schema.
	timeType          = reflect.TypeFor[time.Time]()
	durationType      = reflect.TypeFor[time.Duration]()
	rawMessageType    = reflect.TypeFor[json.RawMessage]()
	numberType        = reflect.TypeFor[json.Number]()
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
	enumValuerType    = reflect.TypeFor[EnumValuer]()
)

// payloadDocument is the document of the payload M: its version and schema.
func payloadDocument[M Message]() (document, error) {
	name, err := messageTypeOf[M]()
	if err != nil {
		return document{}, err
	}
	return messageDocument(reflect.TypeFor[M](), name)
}

// responseDocument is the document of the answer R to the request M: the reply type of a command
// or query, or the item type of a streaming query.
func responseDocument[M Message, R any]() (document, error) {
	name, err := messageTypeOf[M]()
	if err != nil {
		return document{}, err
	}
	return replyDocument(name, reflect.TypeFor[M](), reflect.TypeFor[R]())
}

// subscriptionDocument is the response document of the subscription query M: the initial type I
// and the update type U under $defs.
func subscriptionDocument[M Message, I, U any]() (document, error) {
	name, err := messageTypeOf[M]()
	if err != nil {
		return document{}, err
	}
	return subscriptionDocumentOf(name, reflect.TypeFor[M](), reflect.TypeFor[I](), reflect.TypeFor[U]())
}

// messageDocument is the document of a type that is a message named name: its own version, and
// its override or its generated schema.
func messageDocument(t reflect.Type, name string) (document, error) {
	version, err := versionOf(t, name)
	if err != nil {
		return document{}, err
	}
	return documentOf(t, name, version, overrideHint)
}

// replyDocument is the document of the reply or item type t of the request type requestType, named
// request. A type that is a Message is titled with its own name, carries its own version and is
// overridden by its own JSONSchema; any other type (Empty, a list, a plain structure, any) is
// titled "<request>.Response" at version 1 and is overridden by the request type's
// ResponseJSONSchema or by a JSONSchema of its own. Two overrides for one document are an error.
func replyDocument(request string, requestType, t reflect.Type) (document, error) {
	if err := refuseResponseOverride(t, "the reply or stream item type of "+request); err != nil {
		return document{}, err
	}
	name, version, named, err := replyIdentity(request, t)
	if err != nil {
		return document{}, err
	}
	if named {
		if hasResponseOverride(requestType) {
			return document{}, fmt.Errorf("snodra: the reply type %v is a message type: its own JSONSchema() describes the response, so %v.ResponseJSONSchema() is refused (remove one)", t, requestType)
		}
		return documentOf(t, name, version, overrideHint)
	}
	if hasResponseOverride(requestType) {
		if hasOverride(t) {
			return document{}, fmt.Errorf("snodra: two overrides describe the response of %v: %v.ResponseJSONSchema() and %v.JSONSchema() (remove one)", requestType, requestType, t)
		}
	}
	if raw, ok, err := responseOverrideOf(requestType, name); err != nil || ok {
		return document{version: version, schema: raw, override: ok}, err
	}
	return documentOf(t, name, version, responseHint)
}

// replyIdentity is the title and the version of the reply type t of the request named request;
// named tells whether t is a Message, which gives both.
func replyIdentity(request string, t reflect.Type) (name string, version uint32, named bool, err error) {
	name, version = request+".Response", 1
	if t.Kind() == reflect.Interface {
		return name, version, false, nil
	}
	err = safely(t, "MessageType", func() error {
		m, ok := newInstance(t).(Message)
		if !ok {
			return nil
		}
		own := m.MessageType()
		if own == "" {
			return fmt.Errorf("snodra: %v has an empty type name (MessageType returned \"\")", t)
		}
		name, named = own, true
		version, err = versionOf(t, own)
		return err
	})
	return name, version, named, err
}

// subscriptionDocumentOf is the response document of a subscription query named request: titled
// "<request>.Response" at the version of the initial type (1 when it is not a Message), holding
// the initial and the update type as nested schemas. An override of the initial or update type
// would have to be nested, so it is refused; the request type's ResponseJSONSchema describes the
// whole response instead.
func subscriptionDocumentOf(request string, requestType, initial, update reflect.Type) (document, error) {
	title := request + ".Response"
	if err := refuseResponseOverride(initial, "the initial type of "+request); err != nil {
		return document{}, err
	}
	if err := refuseResponseOverride(update, "the update type of "+request); err != nil {
		return document{}, err
	}
	_, version, _, err := replyIdentity(request, initial)
	if err != nil {
		return document{}, err
	}
	g := &generator{title: title, hint: responseHint}
	if hasResponseOverride(requestType) {
		for _, side := range []struct {
			name string
			t    reflect.Type
		}{{"initial", initial}, {"update", update}} {
			if hasOverride(side.t) {
				return document{}, fmt.Errorf("snodra: two overrides describe the response of %v: %v.ResponseJSONSchema() and the %s type %v.JSONSchema() (remove one)", requestType, requestType, side.name, side.t)
			}
		}
	}
	if raw, ok, err := responseOverrideOf(requestType, title); err != nil || ok {
		return document{version: version, schema: raw, override: ok}, err
	}
	nested := func(t reflect.Type, def string) (any, error) {
		if hasOverride(t) {
			return nil, g.fail([]string{def}, "has a JSONSchema() override, which cannot be nested in the response of a subscription query")
		}
		return g.top(t, []string{def})
	}
	i, err := nested(initial, "initial")
	if err != nil {
		return document{}, err
	}
	u, err := nested(update, "update")
	if err != nil {
		return document{}, err
	}
	text, err := writeCanonical(map[string]any{
		"$schema": schemaDialect, "title": title, "type": "object",
		"$defs": map[string]any{"initial": i, "update": u},
	})
	if err != nil {
		return document{}, err
	}
	if err := checkLimits(title, text); err != nil {
		return document{}, err
	}
	return document{version: version, schema: text}, nil
}

// documentOf is the override of t when it has one, else the schema generated for t titled name.
func documentOf(t reflect.Type, name string, version uint32, hint string) (document, error) {
	if raw, ok, err := overrideOf(t, name); err != nil {
		return document{}, err
	} else if ok {
		return document{version: version, schema: raw, override: true}, nil
	}
	text, err := schemaWithHint(t, name, hint)
	if err != nil {
		return document{}, err
	}
	if err := checkLimits(name, text); err != nil {
		return document{}, err
	}
	return document{version: version, schema: text}, nil
}

// newInstance is a pointer to a fresh zero value of t (of what t points to, for a pointer type), so
// that methods with a value receiver and with a pointer receiver are both found.
func newInstance(t reflect.Type) any {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return reflect.New(t).Interface()
}

// safely runs f, turning a panic in a user method into an error naming the type.
func safely(t reflect.Type, method string, f func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("snodra: %v.%s panicked: %v", t, method, r)
		}
	}()
	return f()
}

// versionOf is the version t declares with MessageVersion, 1 without; 0 is an error naming name.
func versionOf(t reflect.Type, name string) (version uint32, err error) {
	version = 1
	err = safely(t, "MessageVersion", func() error {
		if v, ok := newInstance(t).(Versioned); ok {
			version = v.MessageVersion()
		}
		return nil
	})
	if err == nil && version == 0 {
		err = fmt.Errorf("snodra: message type '%s' has version 0: a version is a positive integer (MessageVersion returns 1 for the first)", name)
	}
	return version, err
}

// overrideOf is the checked-in schema t returns from JSONSchema, validated; ok is false when t
// has no such method.
func overrideOf(t reflect.Type, name string) (schema []byte, ok bool, err error) {
	err = safely(t, "JSONSchema", func() error {
		if o, has := newInstance(t).(SchemaOverride); has {
			ok, schema = true, bytes.Clone(o.JSONSchema())
		}
		return nil
	})
	return validatedOverride(name, schema, ok, err)
}

// hasOverride tells whether t has a JSONSchema method.
func hasOverride(t reflect.Type) bool {
	if t.Kind() == reflect.Interface {
		return false
	}
	_, has := newInstance(t).(SchemaOverride)
	return has
}

// hasResponseOverride tells whether the type t has a ResponseJSONSchema method.
func hasResponseOverride(t reflect.Type) bool {
	if t.Kind() == reflect.Interface {
		return false
	}
	_, has := newInstance(t).(ResponseSchemaOverride)
	return has
}

// refuseResponseOverride is an error when t, which is not a request type (an event, a reply, a
// stream item, the initial or update type of a subscription), has a ResponseJSONSchema method: it
// would never be read.
func refuseResponseOverride(t reflect.Type, role string) error {
	if !hasResponseOverride(t) {
		return nil
	}
	return fmt.Errorf("snodra: %v has ResponseJSONSchema(), but it is %s, not a request type: only a command or query type describes its response with it (remove it, or use JSONSchema() for the type's own document)", t, role)
}

// responseOverrideOf is the checked-in schema the request type requestType returns from
// ResponseJSONSchema for the response document titled name, validated; ok is false when it has no
// such method.
func responseOverrideOf(requestType reflect.Type, name string) (schema []byte, ok bool, err error) {
	err = safely(requestType, "ResponseJSONSchema", func() error {
		if o, has := newInstance(requestType).(ResponseSchemaOverride); has {
			ok, schema = true, bytes.Clone(o.ResponseJSONSchema())
		}
		return nil
	})
	return validatedOverride(name, schema, ok, err)
}

func validatedOverride(name string, schema []byte, ok bool, err error) ([]byte, bool, error) {
	if err != nil || !ok {
		return nil, false, err
	}
	if err := checkLimits(name, schema); err != nil {
		return nil, false, err
	}
	if _, err := parseStrict(schema); err != nil {
		return nil, false, fmt.Errorf("The JSON Schema override of '%s' is not valid JSON: %w", name, err)
	}
	return schema, true, nil
}

// checkLimits checks the document of the message type name against the hub's limits, in this order:
// no byte order mark, valid UTF-8, at most 64 KiB, a JSON object, nested at most 100 levels (the
// top level is level 1; only { and [ outside strings count).
func checkLimits(name string, schema []byte) error {
	if bytes.HasPrefix(schema, []byte("\xEF\xBB\xBF")) {
		return fmt.Errorf("The JSON Schema of '%s' starts with a byte order mark; save it as UTF-8 without one", name)
	}
	if !utf8.Valid(schema) {
		return fmt.Errorf("The JSON Schema of '%s' is not valid UTF-8", name)
	}
	if len(schema) > maxSchemaBytes {
		return fmt.Errorf("The JSON Schema of '%s' is %d bytes, over the limit of %d bytes (64 KiB)", name, len(schema), maxSchemaBytes)
	}
	if rest := bytes.TrimLeft(schema, " \t\r\n"); len(rest) == 0 || rest[0] != '{' {
		return fmt.Errorf("The JSON Schema of '%s' must be a JSON object", name)
	}
	depth, deepest, inString, escaped := 0, 0, false, false
	for _, c := range schema {
		if inString {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			if depth++; depth > deepest {
				deepest = depth
			}
		case '}', ']':
			if depth > 0 {
				depth--
			}
		}
	}
	if deepest > maxSchemaDepth {
		return fmt.Errorf("The JSON Schema of '%s' is nested %d levels deep, over the limit of %d levels", name, deepest, maxSchemaDepth)
	}
	return nil
}

// canonicalJSON is the comparison form of one JSON document: every object's keys sorted by code
// point, no whitespace between tokens; number text and string content are kept as written. It
// fails on content that is not exactly one JSON value, and on a repeated object key.
func canonicalJSON(data []byte) ([]byte, error) {
	tree, err := parseStrict(data)
	if err != nil {
		return nil, err
	}
	return writeCanonical(tree)
}

// parseStrict reads exactly one JSON value, keeping numbers as written and refusing a repeated
// object key and any content after the value.
func parseStrict(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	value, err := readValue(dec)
	if errors.Is(err, io.EOF) {
		err = errors.New("the document ends inside a value")
	}
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("unexpected content after the JSON value")
	}
	return value, nil
}

func readValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if errors.Is(err, io.EOF) {
		return nil, errors.New("the document is empty")
	}
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, nil
	}
	if delim == '{' {
		object := map[string]any{}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return nil, err
			}
			name := key.(string)
			if _, repeated := object[name]; repeated {
				return nil, fmt.Errorf("duplicate key %q", name)
			}
			if object[name], err = readValue(dec); err != nil {
				return nil, err
			}
		}
		_, err := dec.Token()
		return object, err
	}
	array := []any{}
	for dec.More() {
		element, err := readValue(dec)
		if err != nil {
			return nil, err
		}
		array = append(array, element)
	}
	_, err = dec.Token()
	return array, err
}

// writeCanonical writes a tree of map[string]any, []any, []string, string, bool, nil and
// json.Number with every object's keys in code point order and no whitespace.
func writeCanonical(tree any) ([]byte, error) {
	var out bytes.Buffer
	if err := writeValue(&out, tree); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func writeValue(out *bytes.Buffer, v any) error {
	switch v := v.(type) {
	case nil:
		out.WriteString("null")
	case bool:
		fmt.Fprintf(out, "%t", v)
	case json.Number:
		out.WriteString(string(v))
	case string:
		return writeString(out, v)
	case []string:
		list := make([]any, len(v))
		for i, s := range v {
			list[i] = s
		}
		return writeValue(out, list)
	case []any:
		out.WriteByte('[')
		for i, element := range v {
			if i > 0 {
				out.WriteByte(',')
			}
			if err := writeValue(out, element); err != nil {
				return err
			}
		}
		out.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				out.WriteByte(',')
			}
			if err := writeString(out, k); err != nil {
				return err
			}
			out.WriteByte(':')
			if err := writeValue(out, v[k]); err != nil {
				return err
			}
		}
		out.WriteByte('}')
	default:
		return fmt.Errorf("cannot write a %T into a schema", v)
	}
	return nil
}

func writeString(out *bytes.Buffer, s string) error {
	var one bytes.Buffer
	enc := json.NewEncoder(&one)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return err
	}
	out.Write(bytes.TrimSuffix(one.Bytes(), []byte("\n")))
	return nil
}

// schemaOf is the canonical document of t, titled title (the message type name, or
// "<request>.Response"): the envelope {"$schema", "title"} merged with the body of t. A pointer
// at the top level drops its nullability; json.RawMessage and any are only the envelope.
//
// The schema follows what encoding/json writes for t, so the properties are the keys the default
// codec writes: tag names, "-" and unexported fields skipped, embedded structs flattened,
// omitempty and omitzero optional, a pointer nullable and optional. Everything outside the
// supported subset fails with an error naming the type and the field.
func schemaOf(t reflect.Type, title string) ([]byte, error) {
	return schemaWithHint(t, title, overrideHint)
}

// schemaWithHint is schemaOf with the place an override of this document goes named in its errors.
func schemaWithHint(t reflect.Type, title, hint string) ([]byte, error) {
	g := &generator{title: title, hint: hint}
	body, err := g.top(t, nil)
	if err != nil {
		return nil, err
	}
	doc := map[string]any{"$schema": schemaDialect, "title": title}
	for k, v := range body {
		doc[k] = v
	}
	return writeCanonical(doc)
}

type generator struct {
	title string
	hint  string
	stack []reflect.Type
	// size is a lower bound of the bytes written so far, so a type that expands without end (many
	// fields of types that each have many fields) stops early instead of building a huge tree.
	size int
}

// top is the body of t with its nullability dropped.
func (g *generator) top(t reflect.Type, path []string) (map[string]any, error) {
	t, _, err := g.dereference(t, path)
	if err != nil {
		return nil, err
	}
	return g.body(t, path, false)
}

func (g *generator) fail(path []string, format string, args ...any) error {
	subject := "the message type"
	if len(path) > 0 {
		subject = fmt.Sprintf("field '%s'", strings.Join(path, "."))
	}
	return fmt.Errorf("Cannot generate a JSON Schema for message type '%s': %s %s. Describe it with a checked-in JSON Schema returned by %s.",
		g.title, subject, fmt.Sprintf(format, args...), g.hint)
}

// dereference follows pointers; nullable tells whether there was one.
func (g *generator) dereference(t reflect.Type, path []string) (base reflect.Type, nullable bool, err error) {
	seen := map[reflect.Type]bool{}
	for t.Kind() == reflect.Pointer {
		if seen[t] {
			return nil, false, g.fail(path, "is recursive: %v points to itself, and a recursive type has no finite schema", t)
		}
		seen[t] = true
		t, nullable = t.Elem(), true
	}
	return t, nullable, nil
}

// embedsOnlyRawMessage tells whether t is a struct whose one field is an anonymous, embedded
// json.RawMessage or *json.RawMessage: encoding/json writes it through the promoted MarshalJSON,
// as the raw value, so it is any JSON value.
func embedsOnlyRawMessage(t reflect.Type) bool {
	if t.Kind() != reflect.Struct || t.NumField() != 1 {
		return false
	}
	f := t.Field(0)
	return f.Anonymous && (f.Type == rawMessageType || f.Type == reflect.PointerTo(rawMessageType))
}

// field is the schema of a value of type t: a pointer is nullable.
func (g *generator) field(t reflect.Type, path []string, quoted bool) (map[string]any, error) {
	base, nullable, err := g.dereference(t, path)
	if err != nil {
		return nil, err
	}
	schema, err := g.body(base, path, quoted)
	if err != nil {
		return nil, err
	}
	if nullable {
		return map[string]any{"anyOf": []any{schema, map[string]any{"type": "null"}}}, nil
	}
	return schema, nil
}

// body is the schema of a non-pointer type t. quoted is the ",string" tag option, which makes
// encoding/json write a number, a boolean or a string as a JSON string.
func (g *generator) body(t reflect.Type, path []string, quoted bool) (map[string]any, error) {
	if err := g.grow(path, len(`{}`)); err != nil {
		return nil, err
	}
	if t.Kind() != reflect.String && reflect.PointerTo(t).Implements(enumValuerType) {
		return nil, g.fail(path, "has the type %v, which has EnumValues but is not a string type; only a string type can be an enum", t)
	}
	switch {
	case t == timeType:
		return map[string]any{"type": "string", "format": "date-time"}, nil
	case t == durationType:
		return nil, g.fail(path, "has the type time.Duration, which has no schema in the supported subset (durations are refused)")
	case t == rawMessageType, embedsOnlyRawMessage(t):
		return map[string]any{}, nil
	case t.Kind() == reflect.Interface:
		if t.NumMethod() == 0 {
			return map[string]any{}, nil
		}
		return nil, g.fail(path, "is polymorphic: %v is an interface, so the schema depends on the value written", t)
	case implementsMarshaler(t):
		return nil, g.fail(path, "has the type %v, which implements json.Marshaler or encoding.TextMarshaler, so its wire form is unknown", t)
	}
	if quoted {
		switch t.Kind() {
		case reflect.Bool, reflect.String,
			reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
			reflect.Float32, reflect.Float64:
			return map[string]any{"type": "string"}, nil
		}
	}
	switch t.Kind() {
	case reflect.Bool:
		return map[string]any{"type": "boolean"}, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return map[string]any{"type": "integer"}, nil
	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}, nil
	case reflect.String:
		return g.stringSchema(t, path)
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 && !implementsMarshaler(reflect.PointerTo(t.Elem())) {
			return map[string]any{"type": "string", "contentEncoding": "base64"}, nil
		}
		return g.array(t, path)
	case reflect.Array:
		return g.array(t, path)
	case reflect.Map:
		return g.mapSchema(t, path)
	case reflect.Struct:
		return g.object(t, path)
	}
	return nil, g.fail(path, "has the type %v, which is outside the supported field types", t)
}

func implementsMarshaler(t reflect.Type) bool {
	p := reflect.PointerTo(t)
	return t.Implements(jsonMarshalerType) || p.Implements(jsonMarshalerType) ||
		t.Implements(textMarshalerType) || p.Implements(textMarshalerType)
}

func (g *generator) stringSchema(t reflect.Type, path []string) (map[string]any, error) {
	if t == numberType {
		return map[string]any{"type": "number"}, nil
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
		return nil, g.fail(path, "has the type %v, whose %v", t, err)
	}
	if !isEnum {
		return map[string]any{"type": "string"}, nil
	}
	if len(values) == 0 {
		return nil, g.fail(path, "has the type %v, whose EnumValues lists no value", t)
	}
	seen := map[string]bool{}
	for _, v := range values {
		if seen[v] {
			return nil, g.fail(path, "has the type %v, whose EnumValues lists %q twice", t, v)
		}
		seen[v] = true
	}
	return map[string]any{"type": "string", "enum": append([]string(nil), values...)}, nil
}

func (g *generator) enter(t reflect.Type, path []string) error {
	for _, open := range g.stack {
		if open == t {
			return g.fail(path, "is recursive: %v contains itself, and a recursive type has no finite schema", t)
		}
	}
	if len(g.stack) >= maxSchemaDepth {
		return g.fail(path, "is nested too deeply or expands without end: %v is more than %d levels deep", t, maxSchemaDepth)
	}
	g.stack = append(g.stack, t)
	return nil
}

// grow adds the least number of bytes a property or a schema takes in the document, and stops
// generation once the document is certainly over the limit.
func (g *generator) grow(path []string, bytes int) error {
	if g.size += bytes; g.size > maxSchemaBytes {
		return g.fail(path, "is nested too deeply or expands without end: the schema is over the limit of %d bytes (64 KiB)", maxSchemaBytes)
	}
	return nil
}

func (g *generator) leave() { g.stack = g.stack[:len(g.stack)-1] }

func (g *generator) array(t reflect.Type, path []string) (map[string]any, error) {
	if err := g.enter(t, path); err != nil {
		return nil, err
	}
	defer g.leave()
	items, err := g.field(t.Elem(), path, false)
	if err != nil {
		return nil, err
	}
	return map[string]any{"type": "array", "items": items}, nil
}

func (g *generator) mapSchema(t reflect.Type, path []string) (map[string]any, error) {
	if t.Key().Kind() != reflect.String {
		return nil, g.fail(path, "has a map with keys of type %v; maps must have string keys", t.Key())
	}
	if reflect.PointerTo(t.Key()).Implements(enumValuerType) {
		return nil, g.fail(path, "has a map keyed by the enum %v; maps must have plain string keys", t.Key())
	}
	if err := g.enter(t, path); err != nil {
		return nil, err
	}
	defer g.leave()
	values, err := g.field(t.Elem(), path, false)
	if err != nil {
		return nil, err
	}
	return map[string]any{"type": "object", "additionalProperties": values}, nil
}

func (g *generator) object(t reflect.Type, path []string) (map[string]any, error) {
	if err := g.enter(t, path); err != nil {
		return nil, err
	}
	defer g.leave()
	properties := map[string]any{}
	var required []string
	for _, f := range structFields(t) {
		at := append(append([]string(nil), path...), f.goName)
		schema, err := g.field(f.typ, at, f.quoted)
		if err != nil {
			return nil, err
		}
		if err := g.grow(at, len(f.name)+len(`"":,`)); err != nil {
			return nil, err
		}
		properties[f.name] = schema
		if !f.optional && !f.viaPointer && f.typ.Kind() != reflect.Pointer {
			required = append(required, f.name)
		}
	}
	schema := map[string]any{"type": "object"}
	if len(properties) > 0 {
		schema["properties"] = properties
	}
	if len(required) > 0 {
		sort.Strings(required)
		schema["required"] = required
	}
	return schema, nil
}

// wireField is one property encoding/json writes for a struct.
type wireField struct {
	name       string
	goName     string
	typ        reflect.Type
	tagged     bool
	optional   bool // omitempty or omitzero
	quoted     bool // the ",string" option
	viaPointer bool // promoted through an embedded pointer, which may be nil: the key may be absent
	depth      int
}

// embeddedStruct is a struct whose fields are promoted into the one being described.
type embeddedStruct struct {
	typ        reflect.Type
	viaPointer bool
}

// structFields are the fields encoding/json writes for the struct type t, selected the way its own
// typeFields does: embedded structs flattened, the shallowest field (then the tagged one) wins a
// name, and a name that stays ambiguous is dropped.
func structFields(t reflect.Type) []wireField {
	var fields []wireField
	var current []embeddedStruct
	next := []embeddedStruct{{typ: t}}
	var count, nextCount map[reflect.Type]int
	visited := map[reflect.Type]bool{}
	for depth := 0; len(next) > 0; depth++ {
		current, next = next, nil
		count, nextCount = nextCount, map[reflect.Type]int{}
		for _, e := range current {
			if visited[e.typ] {
				continue
			}
			visited[e.typ] = true
			for i := 0; i < e.typ.NumField(); i++ {
				sf := e.typ.Field(i)
				if sf.Anonymous {
					ft := sf.Type
					if ft.Kind() == reflect.Pointer {
						ft = ft.Elem()
					}
					if !sf.IsExported() && ft.Kind() != reflect.Struct {
						continue
					}
				} else if !sf.IsExported() {
					continue
				}
				tag := sf.Tag.Get("json")
				if tag == "-" {
					continue
				}
				name, options, _ := strings.Cut(tag, ",")
				if !validTagName(name) {
					name = ""
				}
				ft := sf.Type
				if ft.Name() == "" && ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if name != "" || !sf.Anonymous || ft.Kind() != reflect.Struct {
					f := wireField{
						name: name, goName: sf.Name, typ: sf.Type, tagged: name != "",
						optional:   hasOption(options, "omitempty") || hasOption(options, "omitzero"),
						quoted:     hasOption(options, "string") && quotable(ft),
						viaPointer: e.viaPointer,
						depth:      depth,
					}
					if f.name == "" {
						f.name = sf.Name
					}
					fields = append(fields, f)
					if count[e.typ] > 1 {
						fields = append(fields, f)
					}
					continue
				}
				if nextCount[ft]++; nextCount[ft] == 1 {
					next = append(next, embeddedStruct{typ: ft, viaPointer: e.viaPointer || sf.Type.Kind() == reflect.Pointer})
				}
			}
		}
	}
	var order []string
	byName := map[string][]wireField{}
	for _, f := range fields {
		if _, seen := byName[f.name]; !seen {
			order = append(order, f.name)
		}
		byName[f.name] = append(byName[f.name], f)
	}
	var chosen []wireField
	for _, name := range order {
		group := byName[name]
		shallowest := group[0].depth
		for _, f := range group {
			shallowest = min(shallowest, f.depth)
		}
		var level, tagged []wireField
		for _, f := range group {
			if f.depth != shallowest {
				continue
			}
			level = append(level, f)
			if f.tagged {
				tagged = append(tagged, f)
			}
		}
		switch {
		case len(tagged) == 1:
			chosen = append(chosen, tagged[0])
		case len(tagged) == 0 && len(level) == 1:
			chosen = append(chosen, level[0])
		}
	}
	return chosen
}

// quotable is whether the ",string" tag option applies to a field of type t.
func quotable(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool, reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64:
		return true
	}
	return false
}

func hasOption(options, name string) bool {
	for options != "" {
		var option string
		option, options, _ = strings.Cut(options, ",")
		if option == name {
			return true
		}
	}
	return false
}

// validTagName is encoding/json's rule for the name in a struct tag: letters, digits and some
// punctuation; any other name is ignored and the Go field name is used.
func validTagName(name string) bool {
	if name == "" {
		return false
	}
	for _, c := range name {
		switch {
		case strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", c):
		case !unicode.IsLetter(c) && !unicode.IsDigit(c):
			return false
		}
	}
	return true
}
