package main

import (
	"slices"
	"testing"
)

func TestParseRanges(t *testing.T) {
	// All cases use an object of 1000 bytes, so the last valid byte is 999.
	const size = 1000

	valid := []struct {
		header string
		want   []byteRange
	}{
		{"bytes=0-99", []byteRange{{0, 99}}},
		{"bytes=0-0", []byteRange{{0, 0}}},
		{"bytes=999-999", []byteRange{{999, 999}}},
		// Suffix ranges are the last N bytes, which is how Parquet readers
		// fetch footers.
		{"bytes=-100", []byteRange{{900, 999}}},
		{"bytes=-1000", []byteRange{{0, 999}}},
		{"bytes=-5000", []byteRange{{0, 999}}},
		// Open-ended ranges run through the last byte.
		{"bytes=900-", []byteRange{{900, 999}}},
		{"bytes=0-", []byteRange{{0, 999}}},
		// An end past the object is clamped to the last byte.
		{"bytes=0-99999", []byteRange{{0, 999}}},
		{"bytes=0-50, 100-150", []byteRange{{0, 50}, {100, 150}}},
		{"bytes=0-50,100-150,-10", []byteRange{{0, 50}, {100, 150}, {990, 999}}},
		// The spec says empty list elements should be ignored.
		{"bytes=0-1,,2-3", []byteRange{{0, 1}, {2, 3}}},
		{"bytes= 0-1 ", []byteRange{{0, 1}}},
	}
	for _, tc := range valid {
		t.Run(tc.header, func(t *testing.T) {
			got, err := parseRanges(tc.header, size)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}

	invalid := []string{
		"bytes=",       // no ranges at all
		"bytes=,",      // only empty elements
		"bytes=5",      // missing '-'
		"bytes=-",      // neither start nor end
		"bytes=abc-10", // non-numeric start
		"bytes=10-abc", // non-numeric end
		"bytes=-abc",   // non-numeric suffix length
		"bytes=5-3",    // start after end
		"bytes=-0",     // zero-length suffix
		"bytes=--5",    // negative suffix length
		"bytes=1000-",  // start at the object size
		"bytes=5000-6000",
		// One bad range rejects the whole header, so we never start
		// writing a 206 and then fail partway through.
		"bytes=0-50, abc-10",
	}
	for _, header := range invalid {
		t.Run(header, func(t *testing.T) {
			if got, err := parseRanges(header, size); err == nil {
				t.Errorf("expected error, got %v", got)
			}
		})
	}
}

func TestParseRangesEmptyObject(t *testing.T) {
	// Every range is unsatisfiable against a 0-byte object.
	for _, header := range []string{"bytes=0-", "bytes=0-0", "bytes=-1"} {
		t.Run(header, func(t *testing.T) {
			if got, err := parseRanges(header, 0); err == nil {
				t.Errorf("expected error, got %v", got)
			}
		})
	}
}
