package main

import (
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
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

func TestParseRangesLimits(t *testing.T) {
	const size = 1000

	// manyRanges builds a header with n non-overlapping 10-byte ranges.
	manyRanges := func(n int) string {
		items := make([]string, n)
		for i := range items {
			items[i] = fmt.Sprintf("%d-%d", i*10, i*10+9)
		}
		return "bytes=" + strings.Join(items, ",")
	}

	if got, err := parseRanges(manyRanges(maxRanges), size); err != nil || len(got) != maxRanges {
		t.Errorf("expected %d ranges to be allowed, got %d ranges and error %v", maxRanges, len(got), err)
	}
	if _, err := parseRanges(manyRanges(maxRanges+1), size); err == nil {
		t.Errorf("expected more than %d ranges to be rejected", maxRanges)
	}

	// Overlapping ranges are fine as long as their total stays within the
	// object size.
	if _, err := parseRanges("bytes=0-9,5-14", size); err != nil {
		t.Errorf("expected small overlapping ranges to be allowed, got %v", err)
	}
	if _, err := parseRanges("bytes=0-499,500-999", size); err != nil {
		t.Errorf("expected ranges totaling the object size to be allowed, got %v", err)
	}
	for _, header := range []string{
		"bytes=0-,0-",         // whole object twice
		"bytes=0-500,500-999", // one byte over
		"bytes=-600,-600",
	} {
		if got, err := parseRanges(header, size); err == nil {
			t.Errorf("%s: expected ranges totaling more than the object size to be rejected, got %v", header, got)
		}
	}
}

func TestGCSDecompressed(t *testing.T) {
	cases := []struct {
		stored, served string
		want           bool
	}{
		// Stored as gzip but served without it: GCS decompressed it, which
		// happens when the client doesn't accept gzip, and also for
		// "doubly compressed" objects even when it does.
		{"gzip", "", true},
		// Served as stored, so GCS honored the range.
		{"gzip", "gzip", false},
		{"", "", false},
		// GCS only decompresses gzip.
		{"br", "br", false},
	}
	for _, tc := range cases {
		t.Run(tc.stored+"->"+tc.served, func(t *testing.T) {
			if got := gcsDecompressed(tc.stored, tc.served); got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// fakeOpener returns an open func for writeMultipartRanges that reads from an
// in-memory object, standing in for GCS range reads.
func fakeOpener(object string) func(start, length int64) (io.ReadCloser, error) {
	return func(start, length int64) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(object[start : start+length])), nil
	}
}

func TestWriteMultipartRanges(t *testing.T) {
	object := "0123456789abcdefghijklmnopqrstuvwxyz"
	ranges := []byteRange{{0, 3}, {10, 15}, {35, 35}}

	rec := httptest.NewRecorder()
	open := fakeOpener(object)
	first, _ := open(ranges[0].start, ranges[0].end-ranges[0].start+1)
	writeMultipartRanges(rec, ranges, int64(len(object)), "text/plain", "", first, open)

	if rec.Code != http.StatusPartialContent {
		t.Fatalf("got status %d, want %d", rec.Code, http.StatusPartialContent)
	}
	mediaType, params, err := mime.ParseMediaType(rec.Header().Get("Content-Type"))
	if err != nil {
		t.Fatalf("could not parse Content-Type: %v", err)
	}
	if mediaType != "multipart/byteranges" {
		t.Fatalf("got media type %q, want multipart/byteranges", mediaType)
	}

	// Read the body back with a real multipart reader, so we know clients
	// will be able to parse it.
	want := []struct {
		contentRange string
		body         string
	}{
		{"bytes 0-3/36", "0123"},
		{"bytes 10-15/36", "abcdef"},
		{"bytes 35-35/36", "z"},
	}
	mr := multipart.NewReader(rec.Body, params["boundary"])
	for i, w := range want {
		part, err := mr.NextPart()
		if err != nil {
			t.Fatalf("part %d: %v", i, err)
		}
		if got := part.Header.Get("Content-Type"); got != "text/plain" {
			t.Errorf("part %d: got Content-Type %q, want text/plain", i, got)
		}
		if got := part.Header.Get("Content-Encoding"); got != "" {
			t.Errorf("part %d: got Content-Encoding %q, want none", i, got)
		}
		if got := part.Header.Get("Content-Range"); got != w.contentRange {
			t.Errorf("part %d: got Content-Range %q, want %q", i, got, w.contentRange)
		}
		body, err := io.ReadAll(part)
		if err != nil {
			t.Fatalf("part %d: %v", i, err)
		}
		if string(body) != w.body {
			t.Errorf("part %d: got body %q, want %q", i, body, w.body)
		}
	}
	// The closing boundary should be there, so there are no more parts.
	if _, err := mr.NextPart(); err != io.EOF {
		t.Errorf("expected io.EOF after the last part, got %v", err)
	}
}

func TestWriteMultipartRangesContentEncoding(t *testing.T) {
	// The stand-in bytes don't need to be real gzip; we're only checking
	// where the label ends up.
	object := "0123456789"
	ranges := []byteRange{{0, 1}, {5, 6}}
	open := fakeOpener(object)
	first, _ := open(0, 2)
	rec := httptest.NewRecorder()
	writeMultipartRanges(rec, ranges, int64(len(object)), "text/plain", "gzip", first, open)

	// On the response, clients would try to decode the whole multipart body.
	if got := rec.Header().Get("Content-Encoding"); got != "" {
		t.Errorf("got response Content-Encoding %q, want none", got)
	}
	_, params, err := mime.ParseMediaType(rec.Header().Get("Content-Type"))
	if err != nil {
		t.Fatalf("could not parse Content-Type: %v", err)
	}
	mr := multipart.NewReader(rec.Body, params["boundary"])
	for i := range ranges {
		part, err := mr.NextPart()
		if err != nil {
			t.Fatalf("part %d: %v", i, err)
		}
		if got := part.Header.Get("Content-Encoding"); got != "gzip" {
			t.Errorf("part %d: got Content-Encoding %q, want gzip", i, got)
		}
	}
}

func TestWriteMultipartRangesLaterOpenError(t *testing.T) {
	// If a later range can't be opened, the 206 is already out, so the
	// response should be left without its closing boundary.
	object := "0123456789"
	first, _ := fakeOpener(object)(0, 2)
	open := func(start, length int64) (io.ReadCloser, error) {
		return nil, errors.New("simulated GCS failure")
	}
	rec := httptest.NewRecorder()
	writeMultipartRanges(rec, []byteRange{{0, 1}, {2, 3}}, int64(len(object)), "text/plain", "", first, open)

	if rec.Code != http.StatusPartialContent {
		t.Fatalf("got status %d, want %d", rec.Code, http.StatusPartialContent)
	}
	_, params, _ := mime.ParseMediaType(rec.Header().Get("Content-Type"))
	if strings.Contains(rec.Body.String(), "--"+params["boundary"]+"--") {
		t.Errorf("response has a closing boundary even though a range failed")
	}
}
