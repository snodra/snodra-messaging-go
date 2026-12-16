package snodra

import (
	"errors"
	"strings"
	"testing"
)

// B15: a position is canonical decimal text from 0 to 2^63-1: no sign, no leading zero (0 itself
// excepted), so one position has exactly one text.
func TestADecimalPositionHasExactlyOneText(t *testing.T) {
	for text, want := range map[string]int64{"0": 0, "7": 7, "10": 10, "9223372036854775807": 9223372036854775807} {
		got, err := DecimalPosition(text)
		if err != nil || got != want {
			t.Errorf("%q: %d, %v", text, got, err)
		}
	}
	for _, bad := range []string{"", "007", "00", "+5", "-1", "1.5", "x", " 7", "9223372036854775808", "18446744073709551615"} {
		_, err := DecimalPosition(bad)
		if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "is not an offset") {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

// SG-38: a position that is not an offset is invalid in a compare, never ordered by a fallback.
func TestComparingAPositionThatIsNotAnOffsetIsInvalid(t *testing.T) {
	store := NewMemoryEventStore()
	for _, c := range []struct {
		a, b string
		want int
	}{{"2", "10", -1}, {"10", "2", 1}, {"5", "5", 0}} {
		got, err := store.Compare("0", c.a, c.b)
		if err != nil || got != c.want {
			t.Errorf("Compare(%q, %q) = %d, %v", c.a, c.b, got, err)
		}
	}
	for _, pair := range [][2]string{{"x", "10"}, {"10", "x"}, {"007", "7"}, {"+5", "5"}} {
		if _, err := store.Compare("0", pair[0], pair[1]); !errors.Is(err, ErrInvalid) {
			t.Errorf("Compare(%q, %q): %v", pair[0], pair[1], err)
		}
	}
}
