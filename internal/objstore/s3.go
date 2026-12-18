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
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	emptySHA256    = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	unsignedSHA256 = "UNSIGNED-PAYLOAD"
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
	now        func() time.Time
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
		client = &http.Client{Timeout: 60 * time.Second}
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
		now:        nowFn,
	}, nil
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
		u.RawQuery = query.Encode()
	}
	return u.String()
}

func (s *S3Store) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	fk, err := s.fullKey(key)
	if err != nil {
		return err
	}
	var payloadHash string
	var body io.Reader = r
	var contentLen int64 = size

	if rs, ok := r.(io.ReadSeeker); ok && size >= 0 {
		h := sha256.New()
		n, err := io.Copy(h, rs)
		if err != nil {
			return err
		}
		if _, err := rs.Seek(0, io.SeekStart); err != nil {
			return err
		}
		payloadHash = hex.EncodeToString(h.Sum(nil))
		contentLen = n
	} else {
		data, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		if size >= 0 && int64(len(data)) != size {
			return fmt.Errorf("objstore: read %d bytes, expected %d", len(data), size)
		}
		sum := sha256.Sum256(data)
		payloadHash = hex.EncodeToString(sum[:])
		body = bytes.NewReader(data)
		contentLen = int64(len(data))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.objectURL(fk, nil), body)
	if err != nil {
		return err
	}
	req.ContentLength = contentLen
	req.Header.Set("Content-Type", "application/octet-stream")
	s.signRequest(req, payloadHash)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return s3StatusError(resp)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func (s *S3Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	fk, err := s.fullKey(key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.objectURL(fk, nil), nil)
	if err != nil {
		return nil, err
	}
	s.signRequest(req, emptySHA256)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		return nil, ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		return nil, s3StatusError(resp)
	}
	return resp.Body, nil
}

func (s *S3Store) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if offset < 0 || length < 0 {
		return nil, fmt.Errorf("objstore: invalid range offset=%d length=%d", offset, length)
	}
	if length == 0 {
		return nil, nil
	}
	fk, err := s.fullKey(key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.objectURL(fk, nil), nil)
	if err != nil {
		return nil, err
	}
	end := offset + length - 1
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, end))
	s.signRequest(req, emptySHA256)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return nil, s3StatusError(resp)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusOK {
		if offset >= int64(len(data)) {
			return nil, nil
		}
		sliceEnd := offset + length
		if sliceEnd > int64(len(data)) {
			sliceEnd = int64(len(data))
		}
		return data[offset:sliceEnd], nil
	}
	return data, nil
}

func (s *S3Store) Delete(ctx context.Context, key string) error {
	fk, err := s.fullKey(key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.objectURL(fk, nil), nil)
	if err != nil {
		return err
	}
	s.signRequest(req, emptySHA256)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return s3StatusError(resp)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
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
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, s.objectURL(fk, nil), nil)
	if err != nil {
		return ObjectInfo{}, err
	}
	s.signRequest(req, emptySHA256)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return ObjectInfo{}, err
	}
	defer resp.Body.Close()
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

func (s *S3Store) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	fullPrefix := prefix
	if s.prefix != "" {
		if prefix == "" {
			fullPrefix = s.prefix + "/"
		} else {
			fullPrefix = s.prefix + "/" + strings.TrimPrefix(prefix, "/")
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

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.objectURL("", q), nil)
		if err != nil {
			return nil, err
		}
		s.signRequest(req, emptySHA256)

		resp, err := s.httpClient.Do(req)
		if err != nil {
			return nil, err
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("objstore: s3 list status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		if readErr != nil {
			return nil, readErr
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
		if !res.IsTruncated || res.NextContinuationToken == "" {
			break
		}
		token = res.NextContinuationToken
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].Key < out[j].Key
	})
	return out, nil
}

func (s *S3Store) signRequest(req *http.Request, payloadHash string) {
	if payloadHash == "" {
		payloadHash = unsignedSHA256
	}
	now := s.now().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	if s.accessKey == "" || s.secretKey == "" {
		return
	}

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

func s3StatusError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("objstore: s3 status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
}
