package kafka

import (
	"fmt"
	"math"
	"strconv"

	snodra "github.com/snodra/snodra-messaging-go"
)

// Kafka's offsets are its positions: a record's offset is the position the subscription reports,
// and the offset committed for a group is the next one to read. Acknowledging the record at
// position N therefore stores N+1, and a new subscription of the group starts at the stored
// value. Nothing else in the add-on stores "the last one done".
//
// Segment and position are decimal strings, as they are on the wire and in every library: a
// partition number and an offset. A position is canonical (snodra.DecimalPosition: no sign, no
// leading zero), so one offset has exactly one text; anything else is snodra.ErrInvalid.

// parseSegment reads a partition number: a decimal int32, not negative.
func parseSegment(segment string) (int32, error) {
	partition, err := strconv.ParseInt(segment, 10, 32)
	if err != nil || partition < 0 {
		return 0, fmt.Errorf("%w: segment %q is not a partition", snodra.ErrInvalid, segment)
	}
	return int32(partition), nil
}

// parsePosition reads an offset: a canonical decimal position from 0 to 2^63-1.
func parsePosition(position string) (int64, error) { return snodra.DecimalPosition(position) }

// committedOffset is the offset a group commits for an acknowledgement of position: the next
// offset to read, never the acknowledged one.
func committedOffset(position string) (int64, error) {
	offset, err := parsePosition(position)
	if err != nil {
		return 0, err
	}
	if offset == math.MaxInt64 {
		return 0, fmt.Errorf("%w: position %q has no next offset", snodra.ErrInvalid, position)
	}
	return offset + 1, nil
}

// positionOf formats an offset as a position.
func positionOf(offset int64) string { return strconv.FormatInt(offset, 10) }

// segmentNames formats partition numbers as segment names, in segment order.
func segmentNames(partitions []int32) []string {
	names := make([]string, len(partitions))
	for i, partition := range partitions {
		names[i] = strconv.FormatInt(int64(partition), 10)
	}
	return names
}
