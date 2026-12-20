package lanes

import (
	"fmt"
	"iter"
	"regexp"
	"strconv"
)

const skipMessageFormat = "Skipping %s in test shard %d/%d (it runs in %d)"

// skipMessage must match [skipMessageFormat]; the round-trip test keeps them in sync.
var skipMessage = regexp.MustCompile(`Skipping (\S+) in test shard (\d+)/(\d+) \(it runs in (\d+)\)`)

// Skip identifies the test, the shard that skipped it, and the shard that owns it.
// Index and Owner are one-based.
type Skip struct {
	Test                string
	Index, Total, Owner int
}

// SkipMessage is what testshard logs when a shard skips a test that another shard owns.
// Index and owner are one-based.
func SkipMessage(test string, index, total, owner int) string {
	return fmt.Sprintf(skipMessageFormat, test, index, total, owner)
}

// ParseSkip yields the test name and shard-count text for each sharding skip in message.
func ParseSkip(message string) iter.Seq2[string, string] {
	return func(yield func(string, string) bool) {
		for skip, total := range parseSkips(message) {
			if !yield(skip.Test, total) {
				return
			}
		}
	}
}

// ParseSkips yields each sharding skip in message. A number that overflows an int
// is reported as zero.
func ParseSkips(message string) iter.Seq[Skip] {
	return func(yield func(Skip) bool) {
		for skip := range parseSkips(message) {
			if !yield(skip) {
				return
			}
		}
	}
}

// parseSkips also yields the original shard-count text for ParseSkip.
func parseSkips(message string) iter.Seq2[Skip, string] {
	return func(yield func(Skip, string) bool) {
		for _, match := range skipMessage.FindAllStringSubmatch(message, -1) {
			skip := Skip{Test: match[1], Index: skipNumber(match[2]), Total: skipNumber(match[3]), Owner: skipNumber(match[4])}
			if !yield(skip, match[3]) {
				return
			}
		}
	}
}

func skipNumber(text string) int {
	number, err := strconv.Atoi(text)
	if err != nil {
		return 0
	}
	return number
}
