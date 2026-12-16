package rabbitmq

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/rabbitmq/internal/streamwire"
)

const (
	// adminBudget is the longest one admin call reads the streams for.
	adminBudget = 20 * time.Second
	// quiet is how long a stream may stay silent before it is taken as empty.
	quiet = 1500 * time.Millisecond
)

// admin is the reset side of one subscription (EventStore.Admin). Every call blocks: it talks
// to the event store.
type admin struct {
	store *EventStore
	spec  snodra.SubscriptionSpec
}

// nowPart is one partition with its offsets as they are now.
type nowPart struct {
	part      sourcePart
	stored    uint64
	hasStored bool
	first     uint64
	head      uint64
	lastTime  int64
	empty     bool
}

// Members is the instances reading the subscription now: the management API's consumers with
// the subscription's name on its partitions (distinct `snodra-member` values), plus this
// process's own open subscriptions of the name.
func (a *admin) Members(ctx context.Context) ([]string, error) {
	streams, err := a.streams(ctx)
	if err != nil {
		return nil, err
	}
	members, err := a.store.management.members(ctx, a.spec.Name, streams)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(members))
	for _, member := range members {
		seen[member] = true
	}
	for _, member := range a.store.live.members(a.spec.Source, a.spec.Name) {
		if !seen[member] {
			seen[member] = true
			members = append(members, member)
		}
	}
	sort.Strings(members)
	return members, nil
}

// streams is the partition streams of the source.
func (a *admin) streams(ctx context.Context) ([]string, error) {
	seed, err := a.store.dialAny(ctx, storeConnection)
	if err != nil {
		return nil, err
	}
	defer func() { _ = seed.Close() }()
	layout, err := layoutOf(ctx, seed, a.spec.Source)
	if err != nil {
		return nil, err
	}
	streams := make([]string, 0, len(layout.parts))
	for _, part := range layout.parts {
		streams = append(streams, part.stream)
	}
	return streams, nil
}

// now reads each partition's stored offset and bounds.
func (a *admin) now(ctx context.Context) ([]nowPart, error) {
	ctx, cancel := context.WithTimeout(ctx, adminBudget)
	defer cancel()
	seed, err := a.store.dialAny(ctx, storeConnection)
	if err != nil {
		return nil, err
	}
	layout, err := layoutOf(ctx, seed, a.spec.Source)
	if err != nil {
		_ = seed.Close()
		return nil, err
	}
	all := make([]nowPart, 0, len(layout.parts))
	for _, part := range layout.parts {
		address, err := leaderOf(ctx, seed, part.stream)
		if err != nil {
			_ = seed.Close()
			return nil, err
		}
		connection, err := a.store.dialNode(ctx, address, storeConnection)
		if err != nil {
			_ = seed.Close()
			return nil, err
		}
		stored, found, err := connection.QueryOffset(ctx, a.spec.Name, part.stream)
		if err != nil {
			_ = connection.Close()
			_ = seed.Close()
			return nil, classify("query offset", err)
		}
		first, head, lastTime, empty, err := bounds(ctx, a.store, address, part.stream)
		if err != nil {
			_ = connection.Close()
			_ = seed.Close()
			return nil, err
		}
		if found && stored > head && !empty {
			_ = connection.Close()
			_ = seed.Close()
			return nil, fmt.Errorf("%w: the offset stored for %s on %s (%d) is past the head read (%d)",
				snodra.ErrFailed, a.spec.Name, part.stream, stored, head)
		}
		_ = connection.Close()
		all = append(all, nowPart{
			part:      part,
			stored:    stored,
			hasStored: found,
			first:     first,
			head:      head,
			lastTime:  lastTime,
			empty:     empty,
		})
	}
	_ = seed.Close()
	sort.Slice(all, func(i, j int) bool {
		return snodra.SegmentOrder(all[i].part.segment, all[j].part.segment) < 0
	})
	return all, nil
}

// Plan says where target moves each segment, from the subscription's current offsets.
func (a *admin) Plan(ctx context.Context, target snodra.ResetTarget) ([]snodra.ReplayRange, error) {
	all, err := a.now(ctx)
	if err != nil {
		return nil, err
	}
	rangeOf := func(part nowPart, from uint64) snodra.ReplayRange {
		r := snodra.ReplayRange{Source: a.spec.Source, Segment: part.part.segment, From: strconv.FormatUint(from, 10)}
		if part.hasStored {
			r.Until = strconv.FormatUint(part.stored, 10)
		}
		return r
	}
	switch target := target.(type) {
	case snodra.ResetEarliest:
		ranges := make([]snodra.ReplayRange, 0, len(all))
		for _, part := range all {
			ranges = append(ranges, rangeOf(part, part.first))
		}
		return ranges, nil
	case snodra.ResetLatest:
		ranges := make([]snodra.ReplayRange, 0, len(all))
		for _, part := range all {
			ranges = append(ranges, rangeOf(part, part.head))
		}
		return ranges, nil
	case snodra.ResetTimestamp:
		ranges := make([]snodra.ReplayRange, 0, len(all))
		for _, part := range all {
			from, err := offsetAt(ctx, a.store, part, target.TimestampMs)
			if err != nil {
				return nil, err
			}
			ranges = append(ranges, rangeOf(part, from))
		}
		return ranges, nil
	case snodra.ResetPositions:
		seen := make(map[string]bool, len(target.Positions))
		ranges := make([]snodra.ReplayRange, 0, len(target.Positions))
		for _, requested := range target.Positions {
			if seen[requested.Segment] {
				return nil, fmt.Errorf("%w: segment %s is listed twice", snodra.ErrInvalid, requested.Segment)
			}
			seen[requested.Segment] = true
			var found *nowPart
			for i := range all {
				if all[i].part.segment == requested.Segment {
					found = &all[i]
					break
				}
			}
			if found == nil {
				return nil, fmt.Errorf("%w: the source %s has no segment %s", snodra.ErrInvalid, a.spec.Source, requested.Segment)
			}
			from, err := parseOffset(requested.Position)
			if err != nil {
				return nil, err
			}
			if from > found.head {
				return nil, fmt.Errorf("%w: position %d is past the head (%d) of segment %s", snodra.ErrInvalid, from, found.head, requested.Segment)
			}
			ranges = append(ranges, rangeOf(*found, from))
		}
		sort.Slice(ranges, func(i, j int) bool {
			return snodra.SegmentOrder(ranges[i].Segment, ranges[j].Segment) < 0
		})
		return ranges, nil
	default:
		return nil, fmt.Errorf("%w: unknown reset target %T", snodra.ErrInvalid, target)
	}
}

// Apply moves each range's segment committed position to its From, all or nothing. It refuses
// while an instance reads the subscription.
func (a *admin) Apply(ctx context.Context, ranges []snodra.ReplayRange) error {
	members, err := a.Members(ctx)
	if err != nil {
		return err
	}
	if len(members) > 0 {
		return &snodra.SubscribersActiveError{Members: members}
	}
	all, err := a.now(ctx)
	if err != nil {
		return err
	}
	type move struct {
		part *nowPart
		from uint64
	}
	moves := make([]move, 0, len(ranges))
	for _, requested := range ranges {
		if requested.Source != a.spec.Source {
			return fmt.Errorf("%w: the range's source %q is not the subscription's %q", snodra.ErrInvalid, requested.Source, a.spec.Source)
		}
		var found *nowPart
		for i := range all {
			if all[i].part.segment == requested.Segment {
				found = &all[i]
				break
			}
		}
		if found == nil {
			return fmt.Errorf("%w: the source %s has no segment %s", snodra.ErrInvalid, a.spec.Source, requested.Segment)
		}
		from, err := parseOffset(requested.From)
		if err != nil {
			return err
		}
		if from > found.head {
			return fmt.Errorf("%w: position %d is past the head (%d) of segment %s", snodra.ErrInvalid, from, found.head, requested.Segment)
		}
		moves = append(moves, move{part: found, from: from})
	}
	connections := make(map[string]*streamwire.Conn, len(moves))
	defer func() {
		for _, connection := range connections {
			_ = connection.Close()
		}
	}()
	for _, move := range moves {
		stream := move.part.part.stream
		if connections[stream] != nil {
			continue
		}
		address, err := a.leader(ctx, stream)
		if err != nil {
			return err
		}
		connection, err := a.store.dialNode(ctx, address, storeConnection)
		if err != nil {
			return err
		}
		connections[stream] = connection
	}
	for _, move := range moves {
		connection := connections[move.part.part.stream]
		if err := connection.StoreOffset(a.spec.Name, move.part.part.stream, move.from); err != nil {
			return classify("store offset", err)
		}
	}
	// Read every offset back on the connection that stored it, waiting for the broker's
	// asynchronous store instead of reading a fresh connection too early. An instance that
	// joined meanwhile and stored its own position undoes the reset, which then fails.
	for _, move := range moves {
		connection := connections[move.part.part.stream]
		if err := a.waitStored(ctx, connection, move.part.part.stream, move.from, members); err != nil {
			return err
		}
	}
	return nil
}

// waitStored waits until the broker reads back exactly want, or reports another writer or a
// store that never became visible within storeWait.
func (a *admin) waitStored(ctx context.Context, connection *streamwire.Conn, stream string, want uint64, members []string) error {
	deadline := time.Now().Add(storeWait)
	for {
		queryCtx, cancel := context.WithDeadline(ctx, deadline)
		stored, found, err := connection.QueryOffset(queryCtx, a.spec.Name, stream)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			switch {
			case found && stored == want:
				return nil
			case found && stored != want:
				return &snodra.SubscribersActiveError{Members: members}
			}
		}
		if time.Now().After(deadline) {
			if err == nil {
				return fmt.Errorf("%w: the offset of %s on %s was stored as %d but no read-back came within %s",
					snodra.ErrFailed, a.spec.Name, stream, want, snodra.DurationText(storeWait))
			}
			return fmt.Errorf("%w: the offset of %s on %s was stored as %d but did not read back within %s: %w",
				snodra.ErrFailed, a.spec.Name, stream, want, snodra.DurationText(storeWait), err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (a *admin) leader(ctx context.Context, stream string) (string, error) {
	seed, err := a.store.dialAny(ctx, storeConnection)
	if err != nil {
		return "", err
	}
	defer func() { _ = seed.Close() }()
	return leaderOf(ctx, seed, stream)
}

// bounds is a stream's first offset, its head and its last chunk's time, read on address: first
// the stream's statistics (StreamStats), and no first chunk is empty, with no read; else one read
// of the first chunk and one of the last, each quiet for at most quiet: both quiet is empty, one
// quiet and not the other a failure. A stream found empty is not read again while its statistics
// are unchanged.
func bounds(ctx context.Context, store *EventStore, address, stream string) (first, head uint64, lastTime int64, empty bool, err error) {
	source := boundsSource{
		stats: func(ctx context.Context) (streamwire.StreamStats, error) {
			connection, err := store.dialNode(ctx, address, storeConnection)
			if err != nil {
				return streamwire.StreamStats{}, err
			}
			defer func() { _ = connection.Close() }()
			stats, err := connection.StreamStats(ctx, stream)
			if err != nil {
				return streamwire.StreamStats{}, classify("stream stats", err)
			}
			return stats, nil
		},
		read: func(ctx context.Context, last bool) (streamwire.ChunkHeader, bool, error) {
			spec := streamwire.First()
			if last {
				spec = streamwire.Last()
			}
			return readChunk(ctx, store, address, stream, spec)
		},
	}
	return boundsWith(ctx, eventless, address+"/"+stream, source)
}

// boundsSource is how bounds reads one stream: its statistics, and one chunk (the first, or the
// last with last set), or silence.
type boundsSource struct {
	stats func(ctx context.Context) (streamwire.StreamStats, error)
	read  func(ctx context.Context, last bool) (streamwire.ChunkHeader, bool, error)
}

// eventless is the streams found empty of events, for the whole process.
var eventless = newEventlessStreams()

// eventlessStreams remembers, by node and stream, the statistics a stream was found empty of
// events with: chunks of offset-tracking entries only.
type eventlessStreams struct {
	mu    sync.Mutex
	known map[string]streamwire.StreamStats
}

func newEventlessStreams() *eventlessStreams {
	return &eventlessStreams{known: map[string]streamwire.StreamStats{}}
}

func (e *eventlessStreams) has(key string, stats streamwire.StreamStats) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	known, ok := e.known[key]
	return ok && known == stats
}

func (e *eventlessStreams) remember(key string, stats streamwire.StreamStats) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.known) > 10_000 {
		clear(e.known)
	}
	e.known[key] = stats
}

func (e *eventlessStreams) forget(key string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.known, key)
}

// boundsWith is bounds over source, with cache the streams found event-less.
func boundsWith(ctx context.Context, cache *eventlessStreams, key string, source boundsSource) (first, head uint64, lastTime int64, empty bool, err error) {
	stats, err := source.stats(ctx)
	if err != nil {
		return 0, 0, 0, false, err
	}
	if !stats.HasChunk() {
		return 0, 0, 0, true, nil
	}
	if stats.CommittedChunkID >= 0 && cache.has(key, stats) {
		return 0, 0, 0, true, nil
	}
	type read struct {
		header streamwire.ChunkHeader
		ok     bool
		err    error
	}
	reads := make(chan read, 2)
	for _, last := range []bool{false, true} {
		go func() {
			header, ok, err := source.read(ctx, last)
			reads <- read{header: header, ok: ok, err: err}
		}()
	}
	answers := [2]read{}
	for i := range answers {
		answers[i] = <-reads
		if answers[i].err != nil {
			return 0, 0, 0, false, answers[i].err
		}
	}
	// The reads come in any order; tell the first from the last by the offsets they found.
	firstRead, lastRead := answers[0], answers[1]
	if firstRead.ok && lastRead.ok && firstRead.header.FirstOffset > lastRead.header.FirstOffset {
		firstRead, lastRead = lastRead, firstRead
	}
	switch {
	case !firstRead.ok && !lastRead.ok:
		if stats.CommittedChunkID >= 0 {
			cache.remember(key, stats)
		}
		return 0, 0, 0, true, nil
	case !firstRead.ok || !lastRead.ok:
		return 0, 0, 0, false, fmt.Errorf("%w: the bounds of %s were not read: one read answered, the other did not within %s",
			snodra.ErrFailed, key, snodra.DurationText(quiet))
	}
	cache.forget(key)
	first = firstRead.header.FirstOffset
	head = lastRead.header.FirstOffset + uint64(lastRead.header.Records)
	if head < first {
		first = head
	}
	return first, head, lastRead.header.TimestampMs, false, nil
}

// readChunk reads one chunk at spec, or reports silence within quiet.
func readChunk(ctx context.Context, store *EventStore, address, stream string, spec streamwire.OffsetSpec) (streamwire.ChunkHeader, bool, error) {
	connection, err := store.dialNode(ctx, address, storeConnection)
	if err != nil {
		return streamwire.ChunkHeader{}, false, err
	}
	defer func() { _ = connection.Close() }()
	frames := make(chan streamwire.Frame, 1)
	connection.SetDeliverHandler(func(frame streamwire.Frame) {
		select {
		case frames <- frame:
		default:
		}
	})
	if err := connection.Subscribe(ctx, 1, stream, spec, 1, nil); err != nil {
		return streamwire.ChunkHeader{}, false, classify("subscribe", err)
	}
	timer := time.NewTimer(quiet)
	defer timer.Stop()
	select {
	case frame := <-frames:
		header, err := streamwire.ParseChunkHeader(frame)
		if err != nil {
			return streamwire.ChunkHeader{}, false, fmt.Errorf("%w: %w", snodra.ErrFailed, err)
		}
		return header, true, nil
	case <-timer.C:
		return streamwire.ChunkHeader{}, false, nil
	case <-ctx.Done():
		return streamwire.ChunkHeader{}, false, ctx.Err()
	}
}

// offsetAt is the first offset of a stream written at or after timestamp_ms, else its head.
func offsetAt(ctx context.Context, store *EventStore, part nowPart, timestampMs int64) (uint64, error) {
	if part.empty || part.lastTime < timestampMs {
		return part.head, nil
	}
	address, err := part.leader(ctx, store)
	if err != nil {
		return 0, err
	}
	connection, err := store.dialNode(ctx, address, storeConnection)
	if err != nil {
		return 0, err
	}
	defer func() { _ = connection.Close() }()
	frames := make(chan streamwire.Frame, 16)
	connection.SetDeliverHandler(func(frame streamwire.Frame) {
		select {
		case frames <- frame:
		default:
		}
	})
	if err := connection.Subscribe(ctx, 1, part.part.stream, streamwire.Timestamp(timestampMs), 16, nil); err != nil {
		return 0, classify("subscribe", err)
	}
	deadline := time.Now().Add(adminBudget)
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	for {
		select {
		case frame := <-frames:
			header, err := streamwire.ParseChunkHeader(frame)
			if err != nil {
				return 0, fmt.Errorf("%w: %w", snodra.ErrFailed, err)
			}
			if header.TimestampMs >= timestampMs {
				first := header.FirstOffset
				if first < part.first {
					first = part.first
				}
				return first, nil
			}
			if header.FirstOffset+uint64(header.Records) >= part.head {
				return part.head, nil
			}
			_ = connection.Credit(1, 1)
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-timer.C:
			return 0, fmt.Errorf("%w: the timestamp read of %s did not reach %d within %s",
				snodra.ErrFailed, part.part.stream, timestampMs, snodra.DurationText(adminBudget))
		}
	}
}

func (p nowPart) leader(ctx context.Context, store *EventStore) (string, error) {
	seed, err := store.dialAny(ctx, storeConnection)
	if err != nil {
		return "", err
	}
	defer func() { _ = seed.Close() }()
	return leaderOf(ctx, seed, p.part.stream)
}
