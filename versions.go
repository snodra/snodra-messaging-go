package snodra

import (
	"fmt"
	"reflect"
	"strconv"
	"sync"
)

// The headers that name the contract versions of a request and of an event
// (https://snodra.damoreira.com/docs/library-authors/contracts/, Request headers and Event
// versions). Every request the library sends carries both, every event it publishes carries the
// first, always explicit, also for version 1. The names are reserved: [Header] refuses them.
const (
	payloadVersionHeader  = "snodra-schema-version"
	responseVersionHeader = "snodra-response-schema-version"
)

// requestVersions are the two versions a request carries: the version of the request type and
// the version of the response the caller expects.
type requestVersions struct{ payload, response uint32 }

// defaultVersions are version 1 of both: what a message known only by its wire type carries when
// nothing says otherwise.
var defaultVersions = requestVersions{payload: 1, response: 1}

// set writes both headers into headers, replacing any value there.
func (v requestVersions) set(headers map[string]string) {
	headers[payloadVersionHeader] = formatVersion(v.payload)
	headers[responseVersionHeader] = formatVersion(v.response)
}

func formatVersion(v uint32) string { return strconv.FormatUint(uint64(v), 10) }

// versionsOf are the versions of a request of the message m, named typ, that expects an answer of
// the type response: the version of m's type and the version of the response (the reply of a
// command or query, the item of a streaming query, the initial type of a subscription; 1 when that
// type is not a message with a version). A nil response is version 1.
func versionsOf(m Message, typ string, response reflect.Type) (requestVersions, error) {
	payload, err := versionOf(reflect.TypeOf(m), typ)
	if err != nil {
		return requestVersions{}, err
	}
	reply, err := responseVersionOf(typ, response)
	if err != nil {
		return requestVersions{}, err
	}
	return requestVersions{payload: payload, response: reply}, nil
}

// responseVersionOf is the version of the response document of the request named request whose
// answer is a response: the version of a reply that is a message, else 1.
func responseVersionOf(request string, response reflect.Type) (uint32, error) {
	if response == nil {
		return 1, nil
	}
	_, version, _, err := replyIdentity(request, response)
	return version, err
}

// parseVersion reads a version: ASCII digits without a sign, a leading zero or white space
// ([1-9][0-9]*) that fit an unsigned 32-bit integer.
func parseVersion(value string) (uint32, bool) {
	if value == "" || value[0] < '1' || value[0] > '9' {
		return 0, false
	}
	for i := 1; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseUint(value, 10, 32)
	return uint32(n), err == nil
}

// headerVersion is the version headers names under name: 1 when the header is absent, ok false
// when it is not a version.
func headerVersion(headers map[string]string, name string) (version uint32, ok bool) {
	value, present := headers[name]
	if !present {
		return 1, true
	}
	return parseVersion(value)
}

// recordedVersions are the versions a saga recorded with a command, read from the entry's
// headers: an entry stored before they were recorded has none and reads as version 1.
func recordedVersions(headers map[string]string, typ string) (requestVersions, error) {
	var v requestVersions
	var ok bool
	if v.payload, ok = headerVersion(headers, payloadVersionHeader); !ok {
		return v, fmt.Errorf("snodra: the recorded %s of %s is %q, not a version", payloadVersionHeader, typ, headers[payloadVersionHeader])
	}
	if v.response, ok = headerVersion(headers, responseVersionHeader); !ok {
		return v, fmt.Errorf("snodra: the recorded %s of %s is %q, not a version", responseVersionHeader, typ, headers[responseVersionHeader])
	}
	return v, nil
}

// eventVersionOf is the version of the event type of e, named typ.
func eventVersionOf(t reflect.Type, typ string) (uint32, error) { return versionOf(t, typ) }

// registeredEventVersion is the version of the event type typeName that processor p consumes: the
// one its handlers declare, else (the default processor) the one of the sagas; ok is false when
// neither consumes the type. Every consumer of one type declares the same version.
func (a *App) registeredEventVersion(p *processor, typeName string) (version uint32, ok bool) {
	if handlers := p.handlers[typeName]; len(handlers) > 0 {
		return max(handlers[0].doc.version, 1), true
	}
	if a.sagaRuntime != nil && p.name == DefaultProcessor {
		return a.sagaRuntime.eventVersion(typeName)
	}
	return 0, false
}

// maxSkippedVersions bounds what an instance remembers of the skipped versions it logged: a
// publisher cannot grow the set without limit by inventing versions.
const maxSkippedVersions = 1024

type skipKey struct {
	processor, eventType string
	version              uint32
}

// skippedVersions is the bounded set of (processor, type, version) whose first skip was logged.
type skippedVersions struct {
	mu   sync.Mutex
	seen map[skipKey]struct{}
	full bool // the "too many" line was logged
}

// skipLogResult says what to log for a skipped record.
type skipLogResult int

const (
	skipLogged  skipLogResult = iota // already reported, or the set is full and said so
	firstSkip                        // the first skip of this version: log it
	skipLogFull                      // the set just filled: log the one line that says so
)

// first records the version and reports whether this is its first skip. Once the set holds
// [maxSkippedVersions], nothing more is added and the first call after that reports skipLogFull.
func (s *skippedVersions) first(processor, eventType string, version uint32) skipLogResult {
	key := skipKey{processor, eventType, version}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seen[key]; ok {
		return skipLogged
	}
	if len(s.seen) >= maxSkippedVersions {
		if s.full {
			return skipLogged
		}
		s.full = true
		return skipLogFull
	}
	if s.seen == nil {
		s.seen = map[skipKey]struct{}{}
	}
	s.seen[key] = struct{}{}
	return firstSkip
}
