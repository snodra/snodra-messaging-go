// Package env reads the shared SNODRA_* variables the way every Snodra library reads them
// (https://snodra.damoreira.com/docs/library-authors/configuration/): the core's FromEnv and every
// add-on's FromEnv use it, so a value means the same in each. A third-party add-on may use it too.
//
//   - A variable whose value is empty or only white space is unset.
//   - A boolean is true/false, on/off, yes/no or 1/0, in any case.
//   - A duration is <NAME>_MS (a whole number of milliseconds) or its unit form <NAME> (an integer
//     and ms, s, m, h or d; a bare integer is milliseconds). Both set is refused naming both, even
//     when they agree.
//   - An old name is refused naming its replacement, whatever the new name holds.
//
// Every refusal names the variable and never the value of a secret; the caller wraps it.
package env

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Lookup is the environment: the value of a variable, "" when it is not set.
type Lookup func(name string) string

// Value is the variable trimmed, and whether it is set (not blank).
func Value(get Lookup, name string) (string, bool) {
	v := strings.TrimSpace(get(name))
	return v, v != ""
}

// ParseFlag reads a boolean value of the variable name.
func ParseFlag(name, value string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "true", "on", "yes", "1":
		return true, nil
	case "false", "off", "no", "0":
		return false, nil
	}
	return false, fmt.Errorf("%s is %q: not a boolean (true/false, on/off, yes/no, 1/0)", name, value)
}

// Flag is the boolean variable name; ok is false when it is unset.
func Flag(get Lookup, name string) (value, ok bool, err error) {
	v, set := Value(get, name)
	if !set {
		return false, false, nil
	}
	value, err = ParseFlag(name, v)
	return value, err == nil, err
}

// Integer is the variable name as a base-10 integer from 0 to limit; ok is false when unset.
func Integer(get Lookup, name string, limit int64) (n int64, ok bool, err error) {
	v, set := Value(get, name)
	if !set {
		return 0, false, nil
	}
	n, good := whole(v)
	if !good || n > limit {
		return 0, false, fmt.Errorf("%s is %q: not a whole number from 0 to %d", name, v, limit)
	}
	return n, true, nil
}

// UnitForm is the unit form of a duration's canonical _MS name: the name without _MS.
func UnitForm(msName string) string { return strings.TrimSuffix(msName, "_MS") }

// Duration is the duration of the row whose canonical name is msName (ending _MS), read from it
// or from its unit form; ok is false when neither is set.
func Duration(get Lookup, msName string) (d time.Duration, ok bool, err error) {
	unitName := UnitForm(msName)
	ms, hasMS := Value(get, msName)
	unit, hasUnit := Value(get, unitName)
	switch {
	case hasMS && hasUnit:
		return 0, false, fmt.Errorf("%s and %s are both set: a duration is set once, in one of its forms", msName, unitName)
	case hasMS:
		n, good := whole(ms)
		if !good || n > math.MaxInt64/int64(time.Millisecond) {
			return 0, false, fmt.Errorf("%s is %q: not a whole number of milliseconds (the unit form is %s)", msName, ms, unitName)
		}
		return time.Duration(n) * time.Millisecond, true, nil
	case hasUnit:
		d, good := unitDuration(unit)
		if !good {
			return 0, false, fmt.Errorf("%s is %q: not a duration: an integer with ms, s, m, h or d (a bare integer is milliseconds)", unitName, unit)
		}
		return d, true, nil
	}
	return 0, false, nil
}

// Map reads "key=value,key=value": each entry split at its first '=', keys and values trimmed,
// empty entries skipped, keys keeping their case. An entry without '=' or with an empty key is
// refused naming the variable and the entry.
func Map(name, value string) (map[string]string, error) {
	out := map[string]string{}
	for _, entry := range strings.Split(value, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, v, found := strings.Cut(entry, "=")
		k = strings.TrimSpace(k)
		if !found || k == "" {
			return nil, fmt.Errorf("%s: entry %q is not key=value", name, entry)
		}
		out[k] = strings.TrimSpace(v)
	}
	return out, nil
}

// Rename is an old variable and the one that replaced it.
type Rename struct{ Old, New string }

// RefuseOldNames refuses every old name that is set (not blank), naming each and its replacement
// in one error.
func RefuseOldNames(get Lookup, renames []Rename) error {
	var set []string
	for _, r := range renames {
		if _, ok := Value(get, r.Old); ok {
			set = append(set, fmt.Sprintf("%s is no longer read, use %s", r.Old, r.New))
		}
	}
	if len(set) == 0 {
		return nil
	}
	return errors.New(strings.Join(set, "; "))
}

// whole is text as a non-negative base-10 number of digits only.
func whole(text string) (int64, bool) {
	if text == "" {
		return 0, false
	}
	for _, r := range text {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(text, 10, 64)
	return n, err == nil
}

// unitDuration is <integer>[ms|s|m|h|d]; a bare integer is milliseconds.
func unitDuration(text string) (time.Duration, bool) {
	digits := 0
	for digits < len(text) && text[digits] >= '0' && text[digits] <= '9' {
		digits++
	}
	n, ok := whole(text[:digits])
	if !ok {
		return 0, false
	}
	var per time.Duration
	switch text[digits:] {
	case "", "ms":
		per = time.Millisecond
	case "s":
		per = time.Second
	case "m":
		per = time.Minute
	case "h":
		per = time.Hour
	case "d":
		per = 24 * time.Hour
	default:
		return 0, false
	}
	if n > math.MaxInt64/int64(per) {
		return 0, false
	}
	return time.Duration(n) * per, true
}
