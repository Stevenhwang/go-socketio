package engineio

import (
	"compress/gzip"
	"compress/zlib"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
)

func (s *Server) writePollResponse(w http.ResponseWriter, r *http.Request, data string, compressAllowed bool, cookieSID string, isInitial bool) error {
	rc := s.configSnapshot()
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	if ua := r.UserAgent(); strings.Contains(ua, ";MSIE") || strings.Contains(ua, "Trident/") {
		h.Set("X-XSS-Protection", "0")
	}
	if cookieSID != "" && rc.cfg.Cookie != nil {
		ck := s.buildSIDCookie(cookieSID, rc)
		if ck != nil {
			if prio := rc.cfg.Cookie.Priority; prio != "" {
				h.Add("Set-Cookie", ck.String()+"; Priority="+prio)
			} else {
				http.SetCookie(w, ck)
			}
		}
	}
	h.Set("Content-Type", "text/plain; charset=UTF-8")
	if isInitial {
		s.fireInitialHeaders(h, r)
	}
	s.fireHeaders(h, r)

	payload := []byte(data)
	useGzip, useDeflate := selectHTTPCompression(r, len(payload), rc, compressAllowed)
	switch {
	case useGzip:
		gz, err := gzip.NewWriterLevel(w, rc.httpCompLevel)
		if err != nil {
			gz, _ = gzip.NewWriterLevel(w, gzip.DefaultCompression)
		}
		h.Set("Content-Encoding", "gzip")
		h.Add("Vary", "Accept-Encoding")
		w.WriteHeader(http.StatusOK)
		_, werr := gz.Write(payload)
		cerr := gz.Close()
		if werr != nil {
			return werr
		}
		return cerr
	case useDeflate:
		// RFC 9110 §8.4.2 / Node zlib.createDeflate() uses RFC 1950 zlib framing.
		zw, err := zlib.NewWriterLevel(w, rc.httpCompLevel)
		if err != nil {
			zw, _ = zlib.NewWriterLevel(w, zlib.DefaultCompression)
		}
		h.Set("Content-Encoding", "deflate")
		h.Add("Vary", "Accept-Encoding")
		w.WriteHeader(http.StatusOK)
		_, werr := zw.Write(payload)
		cerr := zw.Close()
		if werr != nil {
			return werr
		}
		return cerr
	default:
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, err := w.Write(payload)
		return err
	}
}

func selectHTTPCompression(r *http.Request, size int, rc resolvedConfig, compressAllowed bool) (useGzip, useDeflate bool) {
	if !rc.httpCompEnabled || !compressAllowed {
		return false, false
	}
	if size < rc.httpCompThreshold {
		return false, false
	}
	ae := r.Header.Get("Accept-Encoding")
	if ae == "" {
		return false, false
	}
	gzipQ, deflateQ := parseAcceptEncoding(ae)
	if gzipQ <= 0 && deflateQ <= 0 {
		return false, false
	}
	if deflateQ > gzipQ {
		return false, true
	}
	if gzipQ > 0 {
		return true, false
	}
	return false, true
}

// parseAcceptEncoding parses an HTTP Accept-Encoding header respecting explicit
// quality weights (including q=0 overrides of "*") and returns quality scores
// for gzip and deflate in [0, 1].
func parseAcceptEncoding(header string) (gzipQ, deflateQ float64) {
	gzipSet, deflateSet := false, false
	var starQ float64
	starSet := false

	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name := part
		qVal := 1.0
		if idx := strings.IndexByte(part, ';'); idx >= 0 {
			name = strings.TrimSpace(part[:idx])
			for _, p := range strings.Split(part[idx+1:], ";") {
				p = strings.TrimSpace(p)
				if len(p) >= 2 && (p[0] == 'q' || p[0] == 'Q') && p[1] == '=' {
					qVal = parseSimpleFloat(strings.TrimSpace(p[2:]))
				}
			}
		}
		if qVal < 0 {
			qVal = 0
		}
		if qVal > 1 {
			qVal = 1
		}
		switch strings.ToLower(name) {
		case "gzip", "x-gzip":
			gzipQ = qVal
			gzipSet = true
		case "deflate":
			deflateQ = qVal
			deflateSet = true
		case "*":
			starQ = qVal
			starSet = true
		}
	}

	if !gzipSet && starSet {
		gzipQ = starQ
	}
	if !deflateSet && starSet {
		deflateQ = starQ
	}
	return gzipQ, deflateQ
}

func parseSimpleFloat(s string) float64 {
	var whole, frac float64
	var fracDiv float64 = 1
	inFrac := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' && !inFrac {
			inFrac = true
			continue
		}
		if c < '0' || c > '9' {
			return 0
		}
		if !inFrac {
			whole = whole*10 + float64(c-'0')
		} else {
			frac = frac*10 + float64(c-'0')
			fracDiv *= 10
		}
	}
	return whole + frac/fracDiv
}

// readLimitedBody reads r.Body enforcing maxBytes, maxChunks (each Read call counts as a chunk),
// and external cancellation channels (socketDone and optional abortDone).
func readLimitedBody(r *http.Request, maxBytes int64, maxChunks int, socketDone <-chan struct{}, abortDone <-chan struct{}) ([]byte, int, error) {
	if maxBytes <= 0 && maxChunks <= 0 && socketDone == nil && abortDone == nil {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			if os.IsTimeout(err) {
				return nil, http.StatusRequestTimeout, ErrHTTPRequestTimeout
			}
			return nil, http.StatusBadRequest, err
		}
		return body, 0, nil
	}

	type readResult struct {
		body   []byte
		status int
		err    error
	}

	if socketDone == nil && abortDone == nil {
		return readBodySync(r.Body, maxBytes, maxChunks)
	}

	resCh := make(chan readResult, 1)
	go func() {
		b, st, err := readBodySync(r.Body, maxBytes, maxChunks)
		resCh <- readResult{body: b, status: st, err: err}
	}()

	select {
	case res := <-resCh:
		return res.body, res.status, res.err
	case <-socketDone:
		_ = r.Body.Close()
		return nil, http.StatusBadRequest, ErrTransportClosed
	case <-abortDone:
		_ = r.Body.Close()
		return nil, http.StatusBadRequest, ErrTransportClosed
	}
}

type countingReader struct {
	r         io.Reader
	maxChunks int
	chunks    int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.chunks++
		if c.maxChunks > 0 && c.chunks > c.maxChunks {
			return n, ErrTooManyChunks
		}
	}
	return n, err
}

func readBodySync(body io.Reader, maxBytes int64, maxChunks int) ([]byte, int, error) {
	var reader io.Reader = body
	if maxChunks > 0 {
		reader = &countingReader{r: body, maxChunks: maxChunks}
	}
	if maxBytes > 0 {
		reader = io.LimitReader(reader, maxBytes+1)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		if err == ErrTooManyChunks {
			return nil, http.StatusRequestEntityTooLarge, ErrTooManyChunks
		}
		if os.IsTimeout(err) {
			return nil, http.StatusRequestTimeout, ErrHTTPRequestTimeout
		}
		return nil, http.StatusBadRequest, err
	}
	if maxBytes > 0 && int64(len(data)) > maxBytes {
		return nil, http.StatusRequestEntityTooLarge, ErrPayloadTooLarge
	}
	return data, 0, nil
}
