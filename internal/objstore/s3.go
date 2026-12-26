package objstore

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	emptySHA256       = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	unsignedSHA256    = "UNSIGNED-PAYLOAD"
	defaultMaxRetries = 3
	defaultRetryDelay = 100 * time.Millisecond
	maxRetryDelay     = 5 * time.Second
	// Keep small full-response fallbacks compatible, but never stream an
	// entire large segment just to reach its trailer.
	maxRangeFallbackPrefix = 1 << 20
)

type S3Config struct {
	Endpoint   string
	Region     string
	Bucket     string
	Prefix     string
	AccessKey  string
	SecretKey  string
	PathStyle  bool
	HTTPClient *http.Client
	MaxRetries int
	RetryDelay time.Duration
	Now        func() time.Time
}

type S3Store struct {
	endpoint   *url.URL
	region     string
	bucket     string
	prefix     string
	accessKey  string
	secretKey  string
	pathStyle  bool
	httpClient *http.Client
	maxRetries int
	retryDelay time.Duration
	now        func() time.Time

	rangeAttempts  atomic.Int64
	rangeBodyBytes atomic.Int64
	rangeFallbacks atomic.Int64
}

// RangeStats counts GetRange HTTP client attempts and response body bytes
// consumed, including retry bodies and discarded prefixes. Transport read-ahead,
// headers, framing, and TLS overhead are outside this measurement.
type RangeStats struct {
	Attempts      int64
	BodyBytes     int64
	FullResponses int64
}

// RangeStats returns cumulative counters for this store.
func (s *S3Store) RangeStats() RangeStats {
	return RangeStats{
		Attempts:      s.rangeAttempts.Load(),
		BodyBytes:     s.rangeBodyBytes.Load(),
		FullResponses: s.rangeFallbacks.Load(),
	}
}

type rangeBody struct {
	io.ReadCloser
	bytes *atomic.Int64
}

func (b rangeBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.bytes.Add(int64(n))
	return n, err
}

type S3Error struct {
	StatusCode int
	Code       string
	Message    string
	RequestID  string
	Raw        string
}

func (e *S3Error) Error() string {
	if e.Code != "" {
		if e.Message != "" {
			return fmt.Sprintf("objstore: s3 status %d (%s): %s", e.StatusCode, e.Code, e.Message)
		}
		return fmt.Sprintf("objstore: s3 status %d (%s)", e.StatusCode, e.Code)
	}
	if e.Raw != "" {
		return fmt.Sprintf("objstore: s3 status %d: %s", e.StatusCode, e.Raw)
	}
	return fmt.Sprintf("objstore: s3 status %d", e.StatusCode)
}

func (e *S3Error) Unwrap() error {
	if e.StatusCode == http.StatusNotFound || e.Code == "NoSuchKey" || e.Code == "NoSuchBucket" {
		return ErrNotFound
	}
	return nil
}

func defaultS3HTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          128,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		},
	}
}

func NewS3Store(cfg S3Config) (*S3Store, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("objstore: s3 bucket is required")
	}
	if cfg.Region == "" {
		cfg.Region = "auto"
	}
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = fmt.Sprintf("https://s3.%s.amazonaws.com", cfg.Region)
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("objstore: invalid s3 endpoint %q", endpoint)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = defaultS3HTTPClient()
	}
	maxRetries := cfg.MaxRetries
	if maxRetries == 0 {
		maxRetries = defaultMaxRetries
	} else if maxRetries < 0 {
		maxRetries = 0
	}
	retryDelay := cfg.RetryDelay
	if retryDelay <= 0 {
		retryDelay = defaultRetryDelay
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	prefix := strings.Trim(cfg.Prefix, "/")
	return &S3Store{
		endpoint:   u,
		region:     cfg.Region,
		bucket:     cfg.Bucket,
		prefix:     prefix,
		accessKey:  cfg.AccessKey,
		secretKey:  cfg.SecretKey,
		pathStyle:  cfg.PathStyle,
		httpClient: client,
		maxRetries: maxRetries,
		retryDelay: retryDelay,
		now:        nowFn,
	}, nil
}

func (s *S3Store) Identity() (endpoint, bucket, prefix string) {
	scheme := strings.ToLower(s.endpoint.Scheme)
	host := strings.ToLower(s.endpoint.Hostname())
	port := s.endpoint.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	authority := host
	if port != "" {
		authority = host + ":" + port
	}
	path := strings.TrimRight(s.endpoint.Path, "/")
	ep := scheme + "://" + authority + path
	return ep, s.bucket, strings.Trim(s.prefix, "/")
}

func (s *S3Store) fullKey(key string) (string, error) {
	cleaned, err := cleanKey(key)
	if err != nil {
		return "", err
	}
	if s.prefix == "" {
		return cleaned, nil
	}
	return s.prefix + "/" + cleaned, nil
}

func (s *S3Store) objectURL(objKey string, query url.Values) string {
	u := *s.endpoint
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	basePath := strings.TrimRight(u.Path, "/")
	if s.pathStyle {
		if objKey == "" {
			u.Path = basePath + "/" + s.bucket
		} else {
			u.Path = basePath + "/" + s.bucket + "/" + objKey
		}
	} else {
		u.Host = s.bucket + "." + u.Host
		if objKey == "" {
			u.Path = basePath + "/"
		} else {
			u.Path = basePath + "/" + objKey
		}
	}
	if len(query) > 0 {
		u.RawQuery = canonicalS3Query(query)
	}
	return u.String()
}

func (s *S3Store) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	fk, err := s.fullKey(key)
	if err != nil {
		return err
	}

	var payloadHash string
	var contentLen int64
	var makeBody func() (io.Reader, error)
	canRetry := true

	if rs, ok := r.(io.ReadSeeker); ok {
		startOff, err := rs.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		h := sha256.New()
		n, err := io.Copy(h, rs)
		if err != nil {
			return err
		}
		if size >= 0 && n != size {
			return fmt.Errorf("objstore: read %d bytes, expected %d", n, size)
		}
		if _, err := rs.Seek(startOff, io.SeekStart); err != nil {
			return err
		}
		payloadHash = hex.EncodeToString(h.Sum(nil))
		contentLen = n
		makeBody = func() (io.Reader, error) {
			if _, err := rs.Seek(startOff, io.SeekStart); err != nil {
				return nil, err
			}
			// Prevent httpClient.Do from closing caller-owned closers (e.g. *os.File) between retries.
			return io.NopCloser(rs), nil
		}
	} else if size >= 0 {
		// Stream known-size non-seekers without buffering; a consumed stream cannot retry.
		payloadHash = unsignedSHA256
		contentLen = size
		canRetry = false
		makeBody = func() (io.Reader, error) {
			return io.LimitReader(r, size), nil
		}
	} else {
		data, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		payloadHash = hex.EncodeToString(sum[:])
		contentLen = int64(len(data))
		makeBody = func() (io.Reader, error) {
			return bytes.NewReader(data), nil
		}
	}

	if contentLen == 0 {
		payloadHash = emptySHA256
		makeBody = func() (io.Reader, error) { return http.NoBody, nil }
	}

	maxRetries := s.maxRetries
	if !canRetry {
		maxRetries = 0
	}
	targetURL := s.objectURL(fk, nil)
	resp, err := s.doWithRetry(ctx, maxRetries, func() (*http.Request, error) {
		body, err := makeBody()
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, targetURL, body)
		if err != nil {
			return nil, err
		}
		req.ContentLength = contentLen
		req.Header.Set("Content-Type", "application/octet-stream")
		s.signRequest(req, payloadHash)
		return req, nil
	})
	if err != nil {
		return err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return s3StatusError(resp)
	}
	return nil
}

func (s *S3Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	fk, err := s.fullKey(key)
	if err != nil {
		return nil, err
	}
	targetURL := s.objectURL(fk, nil)
	resp, err := s.doWithRetry(ctx, s.maxRetries, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return nil, err
		}
		s.signRequest(req, emptySHA256)
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		drainAndClose(resp.Body)
		return nil, ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer drainAndClose(resp.Body)
		return nil, s3StatusError(resp)
	}
	return resp.Body, nil
}

func (s *S3Store) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if offset < 0 || length < 0 || (length > 0 && offset > math.MaxInt64-(length-1)) {
		return nil, fmt.Errorf("objstore: invalid range offset=%d length=%d", offset, length)
	}
	fk, err := s.fullKey(key)
	if err != nil {
		return nil, err
	}
	if length == 0 {
		return nil, nil
	}
	targetURL := s.objectURL(fk, nil)
	rangeHeader := fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
	resp, err := s.doWithRetry(ctx, s.maxRetries, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Range", rangeHeader)
		s.signRequest(req, emptySHA256)
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	// Stop at the requested end on a 200. Draining a full object can
	// download another 8 KiB even for a single-byte range.
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusPartialContent {
		defer resp.Body.Close()
	} else {
		defer drainAndClose(resp.Body)
	}

	switch resp.StatusCode {
	case http.StatusNotFound:
		return nil, ErrNotFound
	case http.StatusRequestedRangeNotSatisfiable:
		return nil, nil
	case http.StatusPartialContent:
		limit := length
		if limit < math.MaxInt64 {
			limit++
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, limit))
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > length {
			return nil, fmt.Errorf("objstore: s3 range response exceeded %d bytes", length)
		}
		return data, nil
	case http.StatusOK:
		s.rangeFallbacks.Add(1)
		if resp.ContentLength > 0 && offset >= resp.ContentLength {
			return nil, nil
		}
		if offset > maxRangeFallbackPrefix {
			return nil, fmt.Errorf("objstore: s3 ignored Range %s: prefix exceeds %d bytes", rangeHeader, maxRangeFallbackPrefix)
		}
		if offset > 0 {
			if _, err := io.CopyN(io.Discard, resp.Body, offset); err != nil {
				if errors.Is(err, io.EOF) {
					return nil, nil
				}
				return nil, err
			}
		}
		return io.ReadAll(io.LimitReader(resp.Body, length))
	default:
		return nil, s3StatusError(resp)
	}
}

func (s *S3Store) Delete(ctx context.Context, key string) error {
	fk, err := s.fullKey(key)
	if err != nil {
		return err
	}
	targetURL := s.objectURL(fk, nil)
	resp, err := s.doWithRetry(ctx, s.maxRetries, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, targetURL, nil)
		if err != nil {
			return nil, err
		}
		s.signRequest(req, emptySHA256)
		return req, nil
	})
	if err != nil {
		return err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return s3StatusError(resp)
	}
	return nil
}

func (s *S3Store) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	cleaned, err := cleanKey(key)
	if err != nil {
		return ObjectInfo{}, err
	}
	fk, err := s.fullKey(cleaned)
	if err != nil {
		return ObjectInfo{}, err
	}
	targetURL := s.objectURL(fk, nil)
	resp, err := s.doWithRetry(ctx, s.maxRetries, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, targetURL, nil)
		if err != nil {
			return nil, err
		}
		s.signRequest(req, emptySHA256)
		return req, nil
	})
	if err != nil {
		return ObjectInfo{}, err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return ObjectInfo{}, ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ObjectInfo{}, s3StatusError(resp)
	}
	size := resp.ContentLength
	if size < 0 {
		if cl := resp.Header.Get("Content-Length"); cl != "" {
			if parsed, err := strconv.ParseInt(cl, 10, 64); err == nil {
				size = parsed
			}
		}
	}
	var modTime time.Time
	if lm := resp.Header.Get("Last-Modified"); lm != "" {
		if t, err := http.ParseTime(lm); err == nil {
			modTime = t.UTC()
		}
	}
	return ObjectInfo{
		Key:     cleaned,
		Size:    size,
		ModTime: modTime,
	}, nil
}

type listBucketResult struct {
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	Contents              []struct {
		Key          string `xml:"Key"`
		Size         int64  `xml:"Size"`
		LastModified string `xml:"LastModified"`
	} `xml:"Contents"`
}

func cleanPrefix(prefix string) (string, error) {
	if prefix == "" {
		return "", nil
	}
	if strings.ContainsRune(prefix, '\\') || strings.ContainsRune(prefix, 0) {
		return "", ErrInvalidKey
	}
	trailing := strings.HasSuffix(prefix, "/")
	cleaned, err := cleanKey(prefix)
	if err != nil {
		if strings.Trim(prefix, "/") == "" {
			return "", nil
		}
		return "", err
	}
	if trailing {
		return cleaned + "/", nil
	}
	return cleaned, nil
}

func (s *S3Store) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	cleanedPrefix, err := cleanPrefix(prefix)
	if err != nil {
		return nil, err
	}
	fullPrefix := cleanedPrefix
	if s.prefix != "" {
		if cleanedPrefix == "" {
			fullPrefix = s.prefix + "/"
		} else {
			fullPrefix = s.prefix + "/" + cleanedPrefix
		}
	}

	var out []ObjectInfo
	token := ""
	for {
		q := url.Values{}
		q.Set("list-type", "2")
		if fullPrefix != "" {
			q.Set("prefix", fullPrefix)
		}
		if token != "" {
			q.Set("continuation-token", token)
		}
		targetURL := s.objectURL("", q)

		resp, err := s.doWithRetry(ctx, s.maxRetries, func() (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
			if err != nil {
				return nil, err
			}
			s.signRequest(req, emptySHA256)
			return req, nil
		})
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			err := s3StatusError(resp)
			drainAndClose(resp.Body)
			return nil, err
		}
		const maxS3ListXMLBytes = 16 << 20
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxS3ListXMLBytes+1))
		drainAndClose(resp.Body)
		if readErr != nil {
			return nil, readErr
		}
		if len(body) > maxS3ListXMLBytes {
			return nil, fmt.Errorf("objstore: s3 list response exceeds %d bytes", maxS3ListXMLBytes)
		}

		var res listBucketResult
		if err := xml.Unmarshal(body, &res); err != nil {
			return nil, fmt.Errorf("objstore: s3 list xml: %w", err)
		}
		for _, item := range res.Contents {
			k := item.Key
			if s.prefix != "" {
				k = strings.TrimPrefix(k, s.prefix+"/")
			}
			var modTime time.Time
			if item.LastModified != "" {
				if t, err := time.Parse(time.RFC3339Nano, item.LastModified); err == nil {
					modTime = t.UTC()
				}
			}
			out = append(out, ObjectInfo{
				Key:     k,
				Size:    item.Size,
				ModTime: modTime,
			})
		}
		if !res.IsTruncated {
			break
		}
		if res.NextContinuationToken == "" {
			return nil, errors.New("objstore: truncated s3 list missing continuation token")
		}
		if res.NextContinuationToken == token {
			return nil, errors.New("objstore: truncated s3 list repeated continuation token")
		}
		token = res.NextContinuationToken
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].Key < out[j].Key
	})
	return out, nil
}

func (s *S3Store) doWithRetry(ctx context.Context, maxRetries int, buildReq func() (*http.Request, error)) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, err := buildReq()
		if err != nil {
			return nil, err
		}
		isRange := req.Header.Get("Range") != ""
		if isRange {
			s.rangeAttempts.Add(1)
		}
		resp, err := s.httpClient.Do(req)
		if isRange && err == nil {
			resp.Body = rangeBody{resp.Body, &s.rangeBodyBytes}
		}
		if err == nil && !mayRetryStatus(resp.StatusCode) {
			return resp, nil
		}
		if err == nil {
			parsedErr := s3StatusError(resp)
			retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), s.now())
			drainAndClose(resp.Body)
			if attempt >= maxRetries || !isRetryableS3Err(parsedErr) {
				return nil, parsedErr
			}
			if waitErr := sleepWithContext(ctx, s.backoffDelay(attempt, retryAfter)); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if attempt >= maxRetries || !isRetryableTransportErr(ctx, err) {
			return nil, err
		}
		if waitErr := sleepWithContext(ctx, s.backoffDelay(attempt, 0)); waitErr != nil {
			return nil, waitErr
		}
	}
}

func (s *S3Store) backoffDelay(attempt int, retryAfter time.Duration) time.Duration {
	shift := min(attempt, 6)
	base := s.retryDelay << shift
	if base > maxRetryDelay {
		base = maxRetryDelay
	}
	half := base / 2
	jittered := base
	if half > 0 {
		jittered = half + time.Duration(rand.Int64N(int64(half)+1))
	}
	if retryAfter > jittered {
		if retryAfter > maxRetryDelay {
			return maxRetryDelay
		}
		return retryAfter
	}
	return jittered
}

func parseRetryAfter(val string, now time.Time) time.Duration {
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(strings.TrimSpace(val)); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(val); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func mayRetryStatus(code int) bool {
	return isRetryableStatus(code) || code == http.StatusBadRequest || code == http.StatusConflict
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func isRetryableS3Err(err error) bool {
	var s3Err *S3Error
	if !errors.As(err, &s3Err) {
		return false
	}
	if isRetryableStatus(s3Err.StatusCode) {
		return true
	}
	switch s3Err.Code {
	case "SlowDown", "RequestTimeout", "InternalError", "ServiceUnavailable", "OperationAborted":
		return true
	default:
		return false
	}
}

func isRetryableTransportErr(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 8192))
	_ = body.Close()
}

func (s *S3Store) signRequest(req *http.Request, payloadHash string) {
	if s.accessKey == "" || s.secretKey == "" {
		return
	}
	if payloadHash == "" {
		payloadHash = unsignedSHA256
	}
	now := s.now().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}

	canonicalHeadersMap := map[string]string{
		"host":                 host,
		"x-amz-content-sha256": payloadHash,
		"x-amz-date":           amzDate,
	}
	if rng := req.Header.Get("Range"); rng != "" {
		canonicalHeadersMap["range"] = strings.TrimSpace(rng)
	}

	headerNames := make([]string, 0, len(canonicalHeadersMap))
	for k := range canonicalHeadersMap {
		headerNames = append(headerNames, k)
	}
	sort.Strings(headerNames)

	var canonicalHeaders strings.Builder
	for _, k := range headerNames {
		canonicalHeaders.WriteString(k)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(canonicalHeadersMap[k])
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(headerNames, ";")

	canonicalURI := canonicalS3URI(req.URL.Path)
	canonicalQuery := canonicalS3Query(req.URL.Query())

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	crSum := sha256.Sum256([]byte(canonicalRequest))
	scope := dateStamp + "/" + s.region + "/s3/aws4_request"
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(crSum[:]),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+s.secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, s.region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	auth := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.accessKey, scope, signedHeaders, signature)
	req.Header.Set("Authorization", auth)
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

func canonicalS3URI(p string) string {
	if p == "" {
		return "/"
	}
	parts := strings.Split(p, "/")
	for i, part := range parts {
		parts[i] = awsURIEncode(part)
	}
	out := strings.Join(parts, "/")
	if !strings.HasPrefix(out, "/") {
		return "/" + out
	}
	return out
}

func canonicalS3Query(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var pairs []string
	for _, k := range keys {
		vals := append([]string(nil), q[k]...)
		sort.Strings(vals)
		ek := awsURIEncode(k)
		for _, v := range vals {
			pairs = append(pairs, ek+"="+awsURIEncode(v))
		}
	}
	return strings.Join(pairs, "&")
}

func awsURIEncode(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

type s3ErrorXML struct {
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
	RequestID string `xml:"RequestId"`
}

func s3StatusError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	raw := strings.TrimSpace(string(body))
	var x s3ErrorXML
	if len(body) > 0 && xml.Unmarshal(body, &x) == nil && (x.Code != "" || x.Message != "") {
		return &S3Error{
			StatusCode: resp.StatusCode,
			Code:       x.Code,
			Message:    x.Message,
			RequestID:  x.RequestID,
			Raw:        raw,
		}
	}
	return &S3Error{
		StatusCode: resp.StatusCode,
		Raw:        raw,
	}
}
