package snodra

import (
	"strconv"
	"time"
)

// DurationText is d as every official library writes a duration in an error or log text: an
// integer and a unit with no space, in the largest unit among ms, s, m, h and d that holds it
// exactly (300ms, 5s, 2m, 90s, 1d). Zero, and anything below 1 ms (truncated to whole
// milliseconds), is 0ms. See
// https://snodra.damoreira.com/docs/library-authors/protocol/#replies-and-errors (Durations in
// texts).
func DurationText(d time.Duration) string {
	millis := d.Milliseconds()
	if millis == 0 {
		return "0ms"
	}
	for _, unit := range [...]struct {
		name string
		size int64
	}{{"d", 86_400_000}, {"h", 3_600_000}, {"m", 60_000}, {"s", 1_000}} {
		if millis%unit.size == 0 {
			return strconv.FormatInt(millis/unit.size, 10) + unit.name
		}
	}
	return strconv.FormatInt(millis, 10) + "ms"
}
