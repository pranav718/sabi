FROM golang:1.27-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=none
ARG DATE=unknown

RUN mkdir -p /var/lib/sabi && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${DATE}" \
    -o /out/sabi ./cmd/sabi

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/sabi /usr/local/bin/sabi
COPY --from=builder --chown=65532:65532 /var/lib/sabi /var/lib/sabi

USER 65532:65532
VOLUME ["/var/lib/sabi"]

EXPOSE 8080 4317 4318

ENTRYPOINT ["/usr/local/bin/sabi"]
CMD ["serve", "--data-dir=/var/lib/sabi", "--api-addr=0.0.0.0:8080", "--otlp-grpc-addr=0.0.0.0:4317", "--otlp-http-addr=0.0.0.0:4318"]
