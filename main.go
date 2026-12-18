package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/gorilla/mux"
	"google.golang.org/api/option"
)

var (
	bind         = flag.String("b", "127.0.0.1:8080", "Bind address")
	verbose      = flag.Bool("v", false, "Show access log")
	credentials  = flag.String("c", "", "The path to the keyfile. If not present, client will use your default application credentials.")
	defaultIndex = flag.String("i", "", "The default index file to serve.")
)

var client *storage.Client

func handleError(w http.ResponseWriter, err error) {
	if errors.Is(err, storage.ErrObjectNotExist) {
		// http.StatusForbidden is HTTP 403 Forbidden, which GCS typically returns instead of 404
		http.Error(w, err.Error(), http.StatusForbidden)
	} else {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// rangeNotSatisfiable sends a 416 with Content-Range set the way the
// spec asks for, so the client can still learn the object's size.
func rangeNotSatisfiable(w http.ResponseWriter, size int64) {
	w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
	http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
}

// byteRange is an inclusive range of bytes within an object.
type byteRange struct {
	start, end int64
}

// maxRanges is the most ranges we'll serve in a single request.  The spec
// lets a server reject a request with many ranges, and this keeps a single
// request from fanning out into a huge number of GCS reads.  Clients we know
// of send one range at a time, so this should be plenty.
const maxRanges = 32

// parseRanges parses a Range header value like "bytes=0-50, 100-150, -42"
// into byte ranges clamped to an object of the given size.  We parse and
// validate every range up front so that a bad range is caught before we've
// started writing a 206 response.
func parseRanges(header string, size int64) ([]byteRange, error) {
	var ranges []byteRange
	for _, item := range strings.Split(strings.TrimPrefix(header, "bytes="), ",") {
		item = strings.TrimSpace(item)
		// The spec allows empty list elements and says to ignore them.
		if item == "" {
			continue
		}
		first, last, found := strings.Cut(item, "-")
		if !found {
			return nil, fmt.Errorf("missing '-' in range %q", item)
		}

		var br byteRange
		switch {
		case first == "" && last == "":
			return nil, fmt.Errorf("empty range %q", item)
		case first == "":
			// A suffix range (bytes=-N) means the last N bytes of the
			// object, not bytes 0-N.  Parquet readers fetch footers this
			// way.
			n, err := strconv.ParseInt(last, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("bad suffix length in range %q: %w", item, err)
			}
			br = byteRange{max(size-n, 0), size - 1}
		default:
			start, err := strconv.ParseInt(first, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("bad first byte in range %q: %w", item, err)
			}
			end := size - 1 // open-ended (bytes=N-) means through the end
			if last != "" {
				end, err = strconv.ParseInt(last, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("bad last byte in range %q: %w", item, err)
				}
			}
			br = byteRange{start, min(end, size-1)}
		}

		if br.start >= size || br.start > br.end {
			return nil, fmt.Errorf("unsatisfiable range %q for size %d", item, size)
		}
		ranges = append(ranges, br)
		if len(ranges) > maxRanges {
			return nil, fmt.Errorf("more than %d ranges requested", maxRanges)
		}
	}
	if len(ranges) == 0 {
		return nil, fmt.Errorf("no ranges in %q", header)
	}

	// Overlapping ranges like "bytes=0-,0-,0-" would have us send the whole
	// object several times over from one request.  Capping the total at the
	// object size means a multi-range response is never much bigger than
	// the object itself.  We're deliberately not merging overlapping ranges
	// because legitimate clients don't send them.
	var total int64
	for _, br := range ranges {
		total += br.end - br.start + 1
	}
	if total > size {
		return nil, fmt.Errorf("ranges total %d bytes, more than the object size %d", total, size)
	}
	return ranges, nil
}

// gcsDecompressed reports whether GCS decompressed an object as it sent it
// (what GCS calls decompressive transcoding), given the encoding the object
// is stored with and the encoding of the response.  When this happens, GCS
// ignores any requested range and sends the whole decompressed object.  See
// https://cloud.google.com/storage/docs/transcoding.
//
// We check the response rather than predicting this from the request because
// GCS also decompresses "doubly compressed" objects (like a gzip-encoded
// image) even when the client accepts gzip, and the docs don't say which
// content types count.
//
// NOTE: this relies on storage.Reader's Attrs.ContentEncoding coming from the
// response headers, which is true for the XML and JSON reads we use.  The
// gRPC client fills it from the object's metadata instead, so this check
// would quietly stop working if we ever switched to gRPC.
func gcsDecompressed(storedEncoding, servedEncoding string) bool {
	return storedEncoding == "gzip" && servedEncoding != "gzip"
}

// writeMultipartRanges writes a multipart/byteranges 206 response with one
// part per range.  first is an already-open reader for ranges[0]; the caller
// opens it so that an error (like a missing object) can still go out as a
// proper error response before we've written anything.  open is called for
// each of the remaining ranges.  We stream each range straight through and
// only hold one reader open at a time, since the objects we serve can be
// very large.
func writeMultipartRanges(w http.ResponseWriter, ranges []byteRange, size int64, contentType, contentEncoding string, first io.ReadCloser, open func(start, length int64) (io.ReadCloser, error)) {
	var err error
	mw := multipart.NewWriter(w)
	// We're leaving out Content-Length because computing it means adding up
	// the boundary and part header bytes.  Go sends the response chunked
	// instead.
	w.Header().Set("Content-Type", "multipart/byteranges; boundary="+mw.Boundary())
	w.WriteHeader(http.StatusPartialContent)

	for i, br := range ranges {
		objr := first
		if i > 0 {
			objr, err = open(br.start, br.end-br.start+1)
			if err != nil {
				// The 206 is already sent, so all we can do is stop.  The
				// missing closing boundary tells the client the response is
				// incomplete.
				log.Printf("Could not open range %d-%d: %v", br.start, br.end, err)
				return
			}
		}

		header := textproto.MIMEHeader{}
		if contentType != "" {
			header.Set("Content-Type", contentType)
		}
		// Content-Encoding goes on each part rather than on the response.
		// On the response, clients would take it to mean the whole
		// multipart body is encoded and try to decode it.  The ranges are
		// of the encoded bytes, so a client can't decode a part on its own
		// either, but at least it knows what it got.
		if contentEncoding != "" {
			header.Set("Content-Encoding", contentEncoding)
		}
		header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", br.start, br.end, size))
		part, err := mw.CreatePart(header)
		if err != nil {
			objr.Close()
			log.Printf("Could not write part header for range %d-%d: %v", br.start, br.end, err)
			return
		}
		_, err = io.Copy(part, objr)
		objr.Close()
		if err != nil {
			log.Printf("Could not write range %d-%d: %v", br.start, br.end, err)
			return
		}
	}
	mw.Close()
}

func header(r *http.Request, key string) (string, bool) {
	if r.Header == nil {
		return "", false
	}
	if candidate := r.Header[key]; len(candidate) > 0 {
		return candidate[0], true
	}
	return "", false
}

func setStrHeader(w http.ResponseWriter, key string, value string) {
	if value != "" {
		w.Header().Add(key, value)
	}
}

func setIntHeader(w http.ResponseWriter, key string, value int64) {
	if value > 0 {
		w.Header().Add(key, strconv.FormatInt(value, 10))
	}
}

func setTimeHeader(w http.ResponseWriter, key string, value time.Time) {
	if !value.IsZero() {
		w.Header().Add(key, value.UTC().Format(http.TimeFormat))
	}
}

type wrapResponseWriter struct {
	http.ResponseWriter
	status int
}

func (w *wrapResponseWriter) WriteHeader(status int) {
	w.ResponseWriter.WriteHeader(status)
	w.status = status
}

func wrapper(fn func(w http.ResponseWriter, r *http.Request)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		proc := time.Now()
		writer := &wrapResponseWriter{
			ResponseWriter: w,
			status:         http.StatusOK,
		}
		fn(writer, r)
		addr := r.RemoteAddr
		if ip, found := header(r, "X-Forwarded-For"); found {
			addr = ip
		}
		if *verbose {
			log.Printf("[%s] %.3f %d %s %s",
				addr,
				time.Now().Sub(proc).Seconds(),
				writer.status,
				r.Method,
				r.URL,
			)
		}
	}
}

func fetchObjectAttrs(ctx context.Context, bucket, object string) (*storage.ObjectAttrs, error) {
	var err error
	var indexAppended bool
	if object == "" && *defaultIndex != "" {
		object, err = url.JoinPath(object, *defaultIndex)
		if err != nil {
			return nil, err
		}
		indexAppended = true
	}

	attrs, err := client.Bucket(bucket).Object(strings.TrimSuffix(object, "/")).Attrs(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			if *defaultIndex == "" || indexAppended {
				return nil, err
			}
			object, err = url.JoinPath(object, *defaultIndex)
			if err != nil {
				return nil, err
			}
			return client.Bucket(bucket).Object(object).Attrs(ctx)
		}
		return nil, err
	}
	return attrs, nil
}

func proxy(w http.ResponseWriter, r *http.Request) {
	params := mux.Vars(r)

	// handle case where an index.html exists and a "directory" was requested.
	var object string
	if strings.HasSuffix(params["object"], "/") {
		object = params["object"] + "index.html"
	} else {
		object = params["object"]
	}

	attrs, err := fetchObjectAttrs(r.Context(), params["bucket"], object)
	if err != nil {
		handleError(w, err)
		return
	}
	if lastStrs, ok := r.Header["If-Modified-Since"]; ok && len(lastStrs) > 0 {
		last, err := http.ParseTime(lastStrs[0])
		if *verbose && err != nil {
			log.Printf("could not parse If-Modified-Since: %v", err)
		}
		if !attrs.Updated.Truncate(time.Second).After(last) {
			w.WriteHeader(304)
			return
		}
	}

	if r.Method == http.MethodHead {
		setTimeHeader(w, "Last-Modified", attrs.Updated)
		setStrHeader(w, "Content-Type", attrs.ContentType)
		setStrHeader(w, "Content-Language", attrs.ContentLanguage)
		setStrHeader(w, "Cache-Control", attrs.CacheControl)
		setStrHeader(w, "Content-Encoding", attrs.ContentEncoding)
		setStrHeader(w, "Content-Disposition", attrs.ContentDisposition)
		setIntHeader(w, "Content-Length", attrs.Size)
		setStrHeader(w, "Accept-Ranges", "bytes")
		setStrHeader(w, "Server", "UploadServer")
		return
	}

	gzipAcceptable := strings.Contains(r.Header.Get("Accept-Encoding"), "gzip")
	range_header := r.Header.Get("Range")
	if strings.HasPrefix(range_header, "bytes=") {
		log.Printf("Range header detected: %s", range_header)
		ranges, err := parseRanges(range_header, attrs.Size)
		if err != nil {
			log.Printf("Rejecting range: %v", err)
			rangeNotSatisfiable(w, attrs.Size)
			return
		}
		obj := client.Bucket(attrs.Bucket).Object(attrs.Name).ReadCompressed(gzipAcceptable)

		// Open the first range before writing anything, so that an error can
		// still go out as a proper error response and so we can check
		// whether GCS honored the range at all.
		start_byte, end_byte := ranges[0].start, ranges[0].end
		log.Printf("Requesting range %v-%v", start_byte, end_byte)
		length := end_byte - start_byte + 1 // range is inclusive w/r/t length
		objr, err := obj.NewRangeReader(r.Context(), start_byte, length)
		if err != nil {
			handleError(w, err)
			return
		}
		if gcsDecompressed(attrs.ContentEncoding, objr.Attrs.ContentEncoding) {
			// GCS ignored the range, so objr has the whole decompressed
			// object.  We can't pick ranges out of it without knowing the
			// decompressed size, and the spec lets a server ignore Range, so
			// we send all of it with a 200 like GCS itself does.
			log.Printf("GCS decompressed %s and ignored the range; sending whole object", attrs.Name)
			writeWholeObject(w, attrs, objr)
			return
		}

		if len(ranges) > 1 {
			log.Printf("Requesting %d ranges", len(ranges))
			setTimeHeader(w, "Last-Modified", attrs.Updated)
			setStrHeader(w, "Content-Language", attrs.ContentLanguage)
			setStrHeader(w, "Cache-Control", attrs.CacheControl)
			setStrHeader(w, "Content-Disposition", attrs.ContentDisposition)
			setStrHeader(w, "Accept-Ranges", "bytes")
			setStrHeader(w, "Server", "UploadServer")
			// GCS didn't decompress the object (we checked above), so every
			// range is in the encoding GCS served the first one in.
			writeMultipartRanges(w, ranges, attrs.Size, attrs.ContentType, objr.Attrs.ContentEncoding, objr,
				func(start, length int64) (io.ReadCloser, error) {
					return obj.NewRangeReader(r.Context(), start, length)
				})
			return
		}

		// The spec forbids a multipart response for a single range, so
		// this is a plain 206.
		setTimeHeader(w, "Last-Modified", attrs.Updated)
		setStrHeader(w, "Content-Type", attrs.ContentType)
		setStrHeader(w, "Content-Language", attrs.ContentLanguage)
		setStrHeader(w, "Cache-Control", attrs.CacheControl)
		setStrHeader(w, "Content-Encoding", objr.Attrs.ContentEncoding)
		setStrHeader(w, "Content-Disposition", attrs.ContentDisposition)
		setStrHeader(w, "Accept-Ranges", "bytes")
		setStrHeader(w, "Server", "UploadServer") // Google specific

		log.Printf("Content length: %v", length)
		setIntHeader(w, "Content-Length", length)
		setStrHeader(w, "Content-Range", fmt.Sprintf("bytes %d-%d/%d", start_byte, end_byte, attrs.Size))
		// Headers have to be set before WriteHeader, otherwise Go
		// silently drops them.
		w.WriteHeader(http.StatusPartialContent)
		io.Copy(w, objr)
	} else {
		objr, err := client.Bucket(attrs.Bucket).Object(attrs.Name).ReadCompressed(gzipAcceptable).NewReader(r.Context())
		if err != nil {
			handleError(w, err)
			return
		}
		writeWholeObject(w, attrs, objr)
	}
}

// writeWholeObject writes a 200 response with the whole object from objr.
func writeWholeObject(w http.ResponseWriter, attrs *storage.ObjectAttrs, objr *storage.Reader) {
	setTimeHeader(w, "Last-Modified", attrs.Updated)
	setStrHeader(w, "Content-Type", attrs.ContentType)
	setStrHeader(w, "Content-Language", attrs.ContentLanguage)
	setStrHeader(w, "Cache-Control", attrs.CacheControl)
	setStrHeader(w, "Content-Encoding", objr.Attrs.ContentEncoding)
	setStrHeader(w, "Content-Disposition", attrs.ContentDisposition)
	setIntHeader(w, "Content-Length", objr.Attrs.Size)
	setStrHeader(w, "Accept-Ranges", "bytes")
	setStrHeader(w, "Server", "UploadServer")
	io.Copy(w, objr)
}

func healthCheck(w http.ResponseWriter, r *http.Request) {
	setStrHeader(w, "Content-Type", "text/plain")
	io.WriteString(w, "OK\n")
}

func main() {
	flag.Parse()

	var err error
	if *credentials != "" {
		client, err = storage.NewClient(context.Background(), option.WithCredentialsFile(*credentials))
	} else {
		client, err = storage.NewClient(context.Background())
	}
	if err != nil {
		log.Fatalf("Failed to create client: %v", err)
	}

	r := mux.NewRouter()
	r.HandleFunc("/_health", wrapper(healthCheck)).Methods("GET", "HEAD")
	r.HandleFunc("/{bucket:[0-9a-zA-Z-_.]+}/{object:.*}", wrapper(proxy)).Methods("GET", "HEAD")

	log.Printf("[service] listening on %s", *bind)
	if err := http.ListenAndServe(*bind, r); err != nil {
		log.Fatal(err)
	}
}
