package lanes

import (
	"fmt"
	"iter"
	"regexp"
)

const skipMessageFormat = "Skipping %s in test shard %d/%d (it runs in %d)"

// skipMessage must match [skipMessageFormat]; the round-trip test keeps them in sync.
var skipMessage = regexp.MustCompile(`Skipping (\S+) in test shard \d+/(\d+) \(it runs in \d+\)`)

// SkipMessage is what testshard logs when a shard skips a test that another shard owns.
// Index and owner are one-based.
func SkipMessage(test string, index, total, owner int) string {
	return fmt.Sprintf(skipMessageFormat, test, index, total, owner)
}

// ParseSkip yields the test name and shard-count text for each sharding skip in message.
func ParseSkip(message string) iter.Seq2[string, string] {
	return func(yield func(string, string) bool) {
		for _, match := range skipMessage.FindAllStringSubmatch(message, -1) {
			if !yield(match[1], match[2]) {
				return
			}
		}
	}
}
