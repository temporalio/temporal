//go:build oracle

package spec

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"testing"
	"time"
)

func oracleDaily(loc *time.Location, h, m int) *compiledCalendar {
	return &compiledCalendar{
		tz:         loc,
		month:      8190,
		dayOfMonth: 0xfffffffe,
		dayOfWeek:  127,
		hour:       1 << h,
		minute:     1 << m,
		second:     1,
	}
}

func TestTransitionOracle(t *testing.T) {
	file, err := os.Open("testdata/transition_cases.txt.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	compressed, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	defer compressed.Close()
	r := bufio.NewReader(compressed)
	zones := map[string]*time.Location{}
	bad := map[string]bool{}
	n, fail := 0, 0
	for {
		var name string
		var transition, after, want int64
		var h, m int
		_, err := fmt.Fscan(r, &name, &transition, &h, &m, &after, &want)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if zones[name] == nil {
			zones[name], err = time.LoadLocation(name)
			if err != nil {
				t.Fatal(err)
			}
		}
		c := oracleDaily(zones[name], h, m)
		got := c.next(time.Unix(after, 0))
		n++
		if !got.Equal(time.Unix(want, 0)) {
			fail++
			bad[name] = true
			if fail <= 10 {
				t.Logf(
					"%s transition %d daily %02d:%02d after %v got %v expected %v",
					name,
					transition,
					h,
					m,
					time.Unix(after, 0).UTC(),
					got.UTC(),
					time.Unix(want, 0).UTC(),
				)
			}
		}
	}
	if n == 0 {
		t.Fatal("empty fixtures")
	}
	t.Logf("%d comparisons, %d mismatches in %d of %d zones", n, fail, len(bad), len(zones))
	if fail > 0 {
		t.Fail()
	}
}

func BenchmarkTransitionSparse(b *testing.B) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		b.Fatal(err)
	}
	c := oracleDaily(loc, 1, 0)
	c.years = yearMatcher{{start: 2100, end: 2100, step: 1}}
	a := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for b.Loop() {
		c.next(a)
	}
}

// A 30-minute gap can invalidate the first candidate and leave a later match in the same hour.
func TestLordHowePartialGap(t *testing.T) {
	loc, err := time.LoadLocation("Australia/Lord_Howe")
	if err != nil {
		t.Fatal(err)
	}
	c := oracleDaily(loc, 2, 15)
	c.minute = 1<<15 | 1<<30
	after := time.Date(2026, 10, 3, 15, 0, 0, 0, time.UTC)
	want := time.Date(2026, 10, 3, 15, 30, 0, 0, time.UTC)
	if got := c.next(after); !got.Equal(want) {
		t.Fatalf("got %v want %v", got, want.In(loc))
	}
}
