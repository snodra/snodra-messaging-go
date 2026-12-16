package rabbitmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/snodra/snodra-messaging-go/rabbitmq/internal/streamwire"
)

// boundsReads is a fake stream for bounds: its statistics, and the chunk each read finds.
type boundsReads struct {
	stats       streamwire.StreamStats
	statsErr    error
	first, last streamwire.ChunkHeader
	firstOK     bool
	lastOK      bool
	reads       atomic.Int64
}

func (b *boundsReads) source() boundsSource {
	return boundsSource{
		stats: func(context.Context) (streamwire.StreamStats, error) { return b.stats, b.statsErr },
		read: func(_ context.Context, last bool) (streamwire.ChunkHeader, bool, error) {
			b.reads.Add(1)
			if last {
				return b.last, b.lastOK, nil
			}
			return b.first, b.firstOK, nil
		},
	}
}

// A stream's bounds read its statistics first: no first chunk is empty with no read; a
// stream found empty is not read again while its statistics are unchanged.
func TestBoundsReadTheStatisticsFirst(t *testing.T) {
	cache := newEventlessStreams()
	empty := &boundsReads{stats: streamwire.StreamStats{FirstChunkID: -1, CommittedChunkID: -1}}
	_, _, _, isEmpty, err := boundsWith(context.Background(), cache, "n1/orders-0", empty.source())
	if err != nil || !isEmpty || empty.reads.Load() != 0 {
		t.Fatalf("no first chunk: empty %v, %d reads, %v", isEmpty, empty.reads.Load(), err)
	}

	// Chunks of offset-tracking entries only: both reads quiet, found empty and remembered.
	tracking := &boundsReads{stats: streamwire.StreamStats{FirstChunkID: 0, CommittedChunkID: 4}}
	_, _, _, isEmpty, err = boundsWith(context.Background(), cache, "n1/orders-1", tracking.source())
	if err != nil || !isEmpty || tracking.reads.Load() != 2 {
		t.Fatalf("an event-less stream: empty %v, %d reads, %v", isEmpty, tracking.reads.Load(), err)
	}
	_, _, _, isEmpty, err = boundsWith(context.Background(), cache, "n1/orders-1", tracking.source())
	if err != nil || !isEmpty || tracking.reads.Load() != 2 {
		t.Fatalf("unchanged statistics are not read again: empty %v, %d reads, %v", isEmpty, tracking.reads.Load(), err)
	}
	// New chunks since: read again.
	tracking.stats.CommittedChunkID = 9
	tracking.first = streamwire.ChunkHeader{FirstOffset: 5, Records: 1}
	tracking.last = streamwire.ChunkHeader{FirstOffset: 9, Records: 2, TimestampMs: 77}
	tracking.firstOK, tracking.lastOK = true, true
	first, head, lastTime, isEmpty, err := boundsWith(context.Background(), cache, "n1/orders-1", tracking.source())
	if err != nil || isEmpty || first != 5 || head != 11 || lastTime != 77 || tracking.reads.Load() != 4 {
		t.Fatalf("after new chunks: %d %d %d %v, %d reads, %v", first, head, lastTime, isEmpty, tracking.reads.Load(), err)
	}

	mixed := &boundsReads{stats: streamwire.StreamStats{FirstChunkID: 0, CommittedChunkID: 1}, lastOK: true}
	if _, _, _, _, err := boundsWith(context.Background(), cache, "n1/orders-2", mixed.source()); err == nil {
		t.Fatal("one quiet read beside one that answered is a failure")
	}
	failing := &boundsReads{statsErr: errors.New("down")}
	if _, _, _, _, err := boundsWith(context.Background(), cache, "n1/orders-3", failing.source()); err == nil || failing.reads.Load() != 0 {
		t.Fatalf("a failed statistics read: %v, %d reads", err, failing.reads.Load())
	}
}
