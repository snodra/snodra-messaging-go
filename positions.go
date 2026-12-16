package snodra

import (
	"fmt"
	"math"
	"strconv"
)

// DecimalPosition reads text as the canonical decimal position every official event store uses:
// ASCII digits only, no sign, no leading zero (0 itself excepted), at most 2^63-1. One position has
// exactly one text, so "007" and "+5" are never read as 7 and 5. Anything else is an error
// wrapping ErrInvalid.
func DecimalPosition(text string) (int64, error) {
	valid := text != "" && (text == "0" || text[0] != '0')
	for i := 0; valid && i < len(text); i++ {
		valid = text[i] >= '0' && text[i] <= '9'
	}
	if valid {
		if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			return n, nil
		}
	}
	return 0, fmt.Errorf("%w: position %q is not an offset (a decimal number from 0 to %d, no leading zero)",
		ErrInvalid, text, int64(math.MaxInt64))
}

// CompareDecimalPositions orders two canonical decimal positions by value; a position that is not
// one is an error wrapping ErrInvalid, never ordered by a fallback.
func CompareDecimalPositions(a, b string) (int, error) {
	x, err := DecimalPosition(a)
	if err != nil {
		return 0, err
	}
	y, err := DecimalPosition(b)
	if err != nil {
		return 0, err
	}
	switch {
	case x < y:
		return -1, nil
	case x > y:
		return 1, nil
	}
	return 0, nil
}
