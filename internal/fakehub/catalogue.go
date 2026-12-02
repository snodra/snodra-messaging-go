package fakehub

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"
	"unicode/utf8"

	"google.golang.org/grpc/codes"

	"github.com/snodra/snodra-messaging-go/internal/hubpb"
)

// The contract rules of a hub with its catalogue on (the reference hub's default): every type of
// command_types, query_types and shared_query_types has exactly one MessageContract and no
// contract names another type; its kind and its shared and subscription flags agree with the
// lists; a schema is a UTF-8 JSON object of at most 64 KiB nested at most 100 levels; an event
// contract names its type once (all INVALID_ARGUMENT); and a contract whose (type, payload
// version, response version) is live with another schema, served by any instance of any service,
// is FAILED_PRECONDITION: a changed schema needs a new version. Schemas are compared in their
// canonical form (keys sorted, no insignificant whitespace). A contract is live while a
// registered stream declares it: a later Register of the stream replaces its contracts (one with
// none strips them) and the end of the stream strips them. A Register is judged against every live
// contract, the instance's own included, so a changed schema at the same version is refused also
// on a re-register. A version of 0 reads as 1.
const (
	maxSchemaBytes = 64 * 1024
	maxSchemaDepth = 100
)

// WithoutCatalogue switches the hub's catalogue off, as a hub started with it off: the contracts
// and event contracts of every Register are ignored (neither judged nor kept), so a Register
// with types and no contracts is accepted. It is for tests that script raw Registers; the default
// judges them.
func WithoutCatalogue() Option { return func(h *Hub) { h.cat.off = true } }

// catalogue is the contracts a hub holds: those of every registered stream, judged by admit. A
// stream is known by a key of the hub's choosing (its *Stream, or a [Router]'s session).
type catalogue struct {
	mu    sync.Mutex
	off   bool
	lives []liveStream
}

type contractKey struct {
	typ              string
	payload, respond uint32
}

type eventKey struct {
	typ     string
	payload uint32
}

// live is what one registered stream declares.
type live struct {
	contracts map[contractKey]canonicalContract
	events    map[eventKey][]byte
	messages  []*hubpb.MessageContract // as declared, for [Hub.Contracts]
	declared  []*hubpb.EventContract   // as declared, for [Hub.EventContracts]
}

type canonicalContract struct{ payload, response []byte }

// Contracts is every live command and query contract, as declared, sorted by type, then payload
// version, then response version; one entry per (type, versions), the first declaration of it.
func (h *Hub) Contracts() []*hubpb.MessageContract { return h.cat.contracts() }

func (c *catalogue) contracts() []*hubpb.MessageContract {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := map[contractKey]bool{}
	var out []*hubpb.MessageContract
	for _, l := range c.lives {
		for _, m := range l.live.messages {
			key := contractKey{m.GetType(), version(m.GetPayloadVersion()), version(m.GetResponseVersion())}
			if !seen[key] {
				seen[key] = true
				out = append(out, m)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.GetType() != b.GetType() {
			return a.GetType() < b.GetType()
		}
		if version(a.GetPayloadVersion()) != version(b.GetPayloadVersion()) {
			return version(a.GetPayloadVersion()) < version(b.GetPayloadVersion())
		}
		return version(a.GetResponseVersion()) < version(b.GetResponseVersion())
	})
	return out
}

// EventContracts is every live event contract, as declared, sorted by type, then payload version;
// one entry per (type, version), the first declaration of it.
func (h *Hub) EventContracts() []*hubpb.EventContract { return h.cat.eventContracts() }

func (c *catalogue) eventContracts() []*hubpb.EventContract {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := map[eventKey]bool{}
	var out []*hubpb.EventContract
	for _, l := range c.lives {
		for _, e := range l.live.declared {
			key := eventKey{e.GetType(), version(e.GetPayloadVersion())}
			if !seen[key] {
				seen[key] = true
				out = append(out, e)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.GetType() != b.GetType() {
			return a.GetType() < b.GetType()
		}
		return version(a.GetPayloadVersion()) < version(b.GetPayloadVersion())
	})
	return out
}

func version(v uint32) uint32 { return max(v, 1) }

// admit judges the Register r of the stream known as s as the hub with its catalogue on does:
// the status to close the stream with, or codes.OK, and, when it is accepted, makes its contracts
// live in place of those of the stream's earlier Register and of any other stream of the instance.
func (c *catalogue) admit(s any, r *hubpb.Register) (codes.Code, string) {
	if c.off {
		return codes.OK, ""
	}
	declared, code, msg := parseContracts(r)
	if code != codes.OK {
		return code, msg
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if code, msg := listsAgree(r, declared); code != codes.OK {
		return code, msg
	}
	// Judged against everything live, the instance's own earlier declaration included, as the
	// reference hub checks before it removes the instance's old registration: a changed schema at
	// the same version is refused even when the instance re-registers alone.
	for key, d := range declared.contracts {
		for _, other := range c.lives {
			if prior, ok := other.live.contracts[key]; ok && (!bytes.Equal(prior.payload, d.payload) || !bytes.Equal(prior.response, d.response)) {
				return codes.FailedPrecondition, fmt.Sprintf("%s (payload %d, response %d) already has a live definition with a different schema; a changed schema needs a new version",
					key.typ, key.payload, key.respond)
			}
		}
	}
	for key, schema := range declared.events {
		for _, other := range c.lives {
			if prior, ok := other.live.events[key]; ok && !bytes.Equal(prior, schema) {
				return codes.FailedPrecondition, fmt.Sprintf("event %s (payload %d) already has a live definition with a different schema; a changed schema needs a new version",
					key.typ, key.payload)
			}
		}
	}
	c.lives = slices.DeleteFunc(c.lives, func(l liveStream) bool { return l.stream == s || l.instance == r.GetInstanceId() })
	if len(declared.contracts) > 0 || len(declared.events) > 0 {
		c.lives = append(c.lives, liveStream{stream: s, instance: r.GetInstanceId(), live: declared})
	}
	return codes.OK, ""
}

// strip makes the contracts of s stop being live: its stream ended.
func (c *catalogue) strip(s any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lives = slices.DeleteFunc(c.lives, func(l liveStream) bool { return l.stream == s })
}

type liveStream struct {
	stream   any
	instance string
	live     *live
}

// parseContracts reads the contracts and event contracts of r: each kind is a command or a query,
// each schema canonical and within the limits, an event has a type and each event type is
// declared once. The lists are not looked at here.
func parseContracts(r *hubpb.Register) (*live, codes.Code, string) {
	l := &live{contracts: map[contractKey]canonicalContract{}, events: map[eventKey][]byte{}}
	for _, c := range r.GetContracts() {
		key := contractKey{c.GetType(), version(c.GetPayloadVersion()), version(c.GetResponseVersion())}
		label := fmt.Sprintf("%s (payload %d, response %d)", key.typ, key.payload, key.respond)
		if c.GetKind() != hubpb.ContractKind_CONTRACT_KIND_COMMAND && c.GetKind() != hubpb.ContractKind_CONTRACT_KIND_QUERY {
			return nil, codes.InvalidArgument, label + " has no kind: a contract is a command or a query"
		}
		payload, err := canonicalSchema(c.GetPayloadSchema())
		if err != nil {
			return nil, codes.InvalidArgument, label + ": " + err.Error()
		}
		response, err := canonicalSchema(c.GetResponseSchema())
		if err != nil {
			return nil, codes.InvalidArgument, label + ": " + err.Error()
		}
		if _, dup := l.contracts[key]; dup || slices.ContainsFunc(l.messages, func(o *hubpb.MessageContract) bool { return o.GetType() == c.GetType() }) {
			return nil, codes.InvalidArgument, label + " is declared more than once: a type has one contract"
		}
		l.contracts[key] = canonicalContract{payload: payload, response: response}
		l.messages = append(l.messages, c)
	}
	for _, e := range r.GetEventContracts() {
		if e.GetType() == "" {
			return nil, codes.InvalidArgument, "event contract has no type: a consumer must name the event type it registers"
		}
		key := eventKey{e.GetType(), version(e.GetPayloadVersion())}
		schema, err := canonicalSchema(e.GetPayloadSchema())
		if err != nil {
			return nil, codes.InvalidArgument, fmt.Sprintf("event %s (payload %d): %v", key.typ, key.payload, err)
		}
		if slices.ContainsFunc(l.declared, func(o *hubpb.EventContract) bool { return o.GetType() == e.GetType() }) {
			return nil, codes.InvalidArgument, fmt.Sprintf("event %s (payload %d) is declared more than once: an event type has one contract", key.typ, key.payload)
		}
		l.events[key] = schema
		l.declared = append(l.declared, e)
	}
	return l, codes.OK, ""
}

// listsAgree checks the contracts of r against its lists: exactly one contract per listed type,
// none for another type, and the kind, shared and subscription flags of each as its lists say.
func listsAgree(r *hubpb.Register, l *live) (codes.Code, string) {
	commands, queries, shared, subscriptions := r.GetCommandTypes(), r.GetQueryTypes(), r.GetSharedQueryTypes(), r.GetSubscriptionQueryTypes()
	listed := map[string]bool{}
	for _, list := range [][]string{commands, queries, shared} {
		for _, t := range list {
			listed[t] = true
		}
	}
	for _, c := range l.messages {
		label := fmt.Sprintf("%s (payload %d, response %d)", c.GetType(), version(c.GetPayloadVersion()), version(c.GetResponseVersion()))
		if !listed[c.GetType()] {
			return codes.InvalidArgument, label + " names a type that is not declared as a command or query"
		}
		command := slices.Contains(commands, c.GetType())
		if (c.GetKind() == hubpb.ContractKind_CONTRACT_KIND_COMMAND) != command ||
			c.GetShared() != slices.Contains(shared, c.GetType()) ||
			c.GetSubscription() != slices.Contains(subscriptions, c.GetType()) {
			return codes.InvalidArgument, label + " disagrees with its declared kind, shared or subscription flag"
		}
	}
	for _, list := range [][]string{commands, queries, shared} {
		for _, t := range list {
			if !slices.ContainsFunc(l.messages, func(c *hubpb.MessageContract) bool { return c.GetType() == t }) {
				return codes.InvalidArgument, "type " + t + " is declared without a contract; this hub's catalogue requires one contract per handled type"
			}
		}
	}
	return codes.OK, ""
}

// canonicalSchema is the document in its canonical form, or why the hub refuses it: over 64 KiB,
// nested deeper than 100 levels, not JSON (UTF-8 included), or not a JSON object.
func canonicalSchema(doc []byte) ([]byte, error) {
	switch {
	case len(doc) > maxSchemaBytes:
		return nil, errors.New("schema document is larger than 64 KiB")
	case bracketDepth(doc) > maxSchemaDepth:
		return nil, errors.New("schema document is nested deeper than 100 levels")
	case !utf8.Valid(doc):
		return nil, errors.New("schema document is not valid JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return nil, errors.New("schema document is not valid JSON")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("schema document is not valid JSON")
	}
	if _, ok := tree.(map[string]any); !ok {
		return nil, errors.New("schema document's top level is not a JSON object")
	}
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(tree); err != nil { // map keys are written sorted
		return nil, errors.New("schema document is not valid JSON")
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

// bracketDepth is the deepest nesting of { and [ outside strings.
func bracketDepth(doc []byte) int {
	depth, deepest := 0, 0
	inString, escaped := false, false
	for _, b := range doc {
		if inString {
			switch {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = true
			case b == '"':
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			deepest = max(deepest, depth)
		case '}', ']':
			depth = max(depth-1, 0)
		}
	}
	return deepest
}
