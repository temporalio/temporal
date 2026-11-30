package failpoint

import "strings"

// Pick makes a seeded choice outside of the failpoints, for example the value of a configuration
// setting of a test harness, that is reproducible with the same seed. It reports whether the name
// is activated, with the draw that a rule makes for a key name, and returns one of the
// alternatives. Without alternatives, or if the name is not activated, the value is the zero value.
// A zero seed is a seed like any other.
func Pick[T any](seed uint64, name string, activation float64, alternatives ...T) (value T, activated bool) {
	mix := nameMix(name)
	// The comparison is positive, so a NaN activation activates nothing.
	if len(alternatives) > 0 && draw(seed, mix, 0) < activation {
		return alternatives[min(int(draw(seed, mix, 1)*float64(len(alternatives))), len(alternatives)-1)], true
	}
	return value, false
}

// nameMix returns the hash of a key name that the draws use, so callers that draw repeatedly for
// the same name compute it once.
func nameMix(name string) uint64 {
	return mix64(fnv64a(name))
}

// draw returns a number in [0, 1) that is a pure function of the seed, the hash of a key name and
// n. Draw 0 decides whether a rule activates the key; draw n of n >= 1 decides whether the n-th
// execution of the key fires. The scope of an execution selects its counter and is not part of the
// hash, so the same seed fires the same execution numbers in every scope.
func draw(seed, nameMix, n uint64) float64 {
	x := mix64(seed ^ nameMix ^ mix64(n+0x9e3779b97f4a7c15))
	return float64(x>>11) / (1 << 53)
}

func fnv64a(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// mix64 is the finalizer of SplitMix64.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// matchPattern reports whether name matches pattern, in which "*" matches any text, including
// none.
func matchPattern(pattern, name string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == name
	}
	if !strings.HasPrefix(name, parts[0]) {
		return false
	}
	name = name[len(parts[0]):]
	last := parts[len(parts)-1]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(name, part)
		if i < 0 {
			return false
		}
		name = name[i+len(part):]
	}
	return strings.HasSuffix(name, last)
}
