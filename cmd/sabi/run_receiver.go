package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/auth"
	"github.com/pranav718/sabi/internal/ingest"
	"google.golang.org/grpc"
)

type runReceiver struct {
	env  []string
	stop func() error
}

func startRunReceiver(sink ingest.Sink, protocol string) (*runReceiver, error) {
	httpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		httpLn.Close()
		return nil, err
	}
	token := rand.Text()
	env, err := runEnvironment(protocol, httpLn.Addr().String(), grpcLn.Addr().String(), token)
	if err != nil {
		httpLn.Close()
		grpcLn.Close()
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	bearer := auth.NewBearer(token)
	h := &http.Server{
		Handler:           bearer.Protect(ingest.NewHTTPServer(sink, 0).Handler()),
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	g := ingest.NewGRPCServer(sink, ingest.WithBearerAuth(bearer), grpc.ConnectionTimeout(2*time.Second))
	httpDone := make(chan error, 1)
	grpcDone := make(chan error, 1)
	go func() { httpDone <- h.Serve(httpLn) }()
	go func() { grpcDone <- g.Serve(grpcLn) }()
	return &runReceiver{env: env, stop: func() error {
		err := shutdown(cancel, g, h)
		if e := <-httpDone; e != http.ErrServerClosed {
			err = errors.Join(err, e)
		}
		if e := <-grpcDone; e != grpc.ErrServerStopped {
			err = errors.Join(err, e)
		}
		return err
	}}, nil
}

func runEnvironment(protocol, httpAddr, grpcAddr, token string) ([]string, error) {
	const prefix = "OTEL_EXPORTER_OTLP_"
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return strings.HasPrefix(key, prefix) && (strings.HasSuffix(key, "_CERTIFICATE") || strings.HasSuffix(key, "_CLIENT_KEY"))
	})
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		existing := cmp.Or(os.Getenv(key), os.Getenv("no_proxy"), os.Getenv("NO_PROXY"))
		if existing == "" {
			existing = "127.0.0.1"
		} else if existing != "*" && !slices.Contains(strings.Split(existing, ","), "127.0.0.1") {
			existing += ",127.0.0.1"
		}
		env = append(env, key+"="+existing)
	}
	base := cmp.Or(os.Getenv(prefix+"PROTOCOL"), "http/protobuf")
	for _, signal := range []string{"", "TRACES", "LOGS", "METRICS"} {
		key := prefix
		if signal != "" {
			key += signal + "_"
		}
		p := cmp.Or(protocol, os.Getenv(key+"PROTOCOL"), base)
		var endpoint string
		switch p {
		case "grpc":
			endpoint = "http://" + grpcAddr
		case "http/protobuf", "http/json":
			endpoint = "http://" + httpAddr
			if signal != "" {
				endpoint += "/v1/" + strings.ToLower(signal)
			}
		default:
			return nil, fmt.Errorf("unsupported OTLP protocol for %sPROTOCOL", key)
		}
		env = append(env, key+"PROTOCOL="+p, key+"ENDPOINT="+endpoint,
			key+"HEADERS=authorization=Bearer%20"+token, key+"INSECURE=true")
	}
	return env, nil
}
