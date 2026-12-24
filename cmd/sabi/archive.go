package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/objstore"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/spf13/cobra"
)

type archiveFlags struct {
	archive     string
	storeID     string
	s3Region    string
	s3Endpoint  string
	s3PathStyle bool
}

func addArchiveFlags(cmd *cobra.Command, af *archiveFlags) {
	f := cmd.Flags()
	f.StringVar(&af.archive, "archive", "", "Read-only archive path or s3://bucket[/prefix] URI (no server required)")
	f.StringVar(&af.storeID, "store-id", "", "Archive store ID when multiple stores share --archive")
	f.StringVar(&af.s3Region, "s3-region", "", "S3 region for an s3:// --archive")
	f.StringVar(&af.s3Endpoint, "s3-endpoint", "", "Custom S3-compatible endpoint URL for an s3:// --archive")
	f.BoolVar(&af.s3PathStyle, "s3-path-style", false, "Use path-style S3 URLs for an s3:// --archive")
}

func resolveCommandClient(ctx context.Context, cmd *cobra.Command, af archiveFlags) (apiClient, func(), error) {
	target := strings.TrimSpace(af.archive)
	storeID := strings.TrimSpace(af.storeID)
	if cmd.Flags().Changed("archive") && target == "" {
		return apiClient{}, nil, errors.New("--archive must not be empty")
	}
	if target == "" {
		if cmd.Flags().Changed("store-id") || strings.TrimSpace(af.s3Region) != "" || strings.TrimSpace(af.s3Endpoint) != "" || af.s3PathStyle {
			return apiClient{}, nil, errors.New("--store-id, --s3-region, --s3-endpoint, and --s3-path-style require --archive")
		}
		return clientFor(cmd), func() {}, nil
	}
	if cmd.Flags().Changed("store-id") && storeID == "" {
		return apiClient{}, nil, errors.New("--store-id must not be empty")
	}
	if cmd.Flags().Changed("addr") || cmd.Flags().Changed("auth-token") {
		return apiClient{}, nil, errors.New("--archive cannot be combined with --addr or --auth-token")
	}

	store, err := openArchiveStore(target, af)
	if err != nil {
		return apiClient{}, nil, err
	}
	eng, err := storage.OpenArchive(ctx, store, storage.ArchiveOptions{StoreID: storeID})
	if err != nil {
		return apiClient{}, nil, err
	}
	srv := api.New(eng, 0)
	cleanup := func() {
		srv.Close()
		_ = eng.Close()
	}
	return apiClient{handler: srv}, cleanup, nil
}

func openArchiveStore(target string, af archiveFlags) (objstore.Store, error) {
	if strings.HasPrefix(strings.ToLower(target), "s3://") {
		u, err := url.Parse(target)
		bucket := ""
		if err == nil {
			bucket = u.Hostname()
		}
		if err != nil || bucket == "" || u.Host != bucket || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(target, "#") {
			return nil, fmt.Errorf("invalid s3:// archive URI %q: expected s3://bucket[/prefix]", target)
		}
		endpoint := strings.TrimSpace(af.s3Endpoint)
		region := strings.TrimSpace(af.s3Region)
		if endpoint != "" {
			eu, err := url.Parse(endpoint)
			if err != nil || (eu.Scheme != "http" && eu.Scheme != "https") || eu.Hostname() == "" {
				return nil, fmt.Errorf("invalid --s3-endpoint %q: must be an http or https URL with a host", af.s3Endpoint)
			}
		} else if region == "" {
			return nil, errors.New("--s3-region is required when --s3-endpoint is not set")
		}
		accessKey, secretKey, err := resolveS3Credentials()
		if err != nil {
			return nil, err
		}
		return objstore.NewS3Store(objstore.S3Config{
			Endpoint:  endpoint,
			Region:    region,
			Bucket:    bucket,
			Prefix:    strings.TrimPrefix(u.Path, "/"),
			AccessKey: accessKey,
			SecretKey: secretKey,
			PathStyle: af.s3PathStyle,
		})
	}

	if strings.TrimSpace(af.s3Region) != "" || strings.TrimSpace(af.s3Endpoint) != "" || af.s3PathStyle {
		return nil, errors.New("--s3-region, --s3-endpoint, and --s3-path-style require an s3:// --archive")
	}
	dir := target
	if strings.HasPrefix(strings.ToLower(target), "file://") {
		u, err := url.Parse(target)
		if err != nil || u.Path == "" {
			return nil, fmt.Errorf("invalid file:// archive URI %q", target)
		}
		dir = u.Path
	}
	return objstore.NewReadOnlyLocalStore(dir)
}

type archiveResponseWriter struct {
	header   http.Header
	code     int
	body     bytes.Buffer
	overflow bool
}

func (w *archiveResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *archiveResponseWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
}

func (w *archiveResponseWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	if w.overflow {
		return len(p), nil
	}
	remain := (maxAPIResponseBytes + 1) - w.body.Len()
	if remain <= 0 {
		w.overflow = true
		return len(p), nil
	}
	if len(p) > remain {
		w.body.Write(p[:remain])
		w.overflow = true
		return len(p), nil
	}
	return w.body.Write(p)
}
