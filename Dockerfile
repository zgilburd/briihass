# ── Builder ───────────────────────────────────────────────────────────────────
FROM golang:1.27.5@sha256:136941523eae697a27517a6ecc060bdb3638096779dc6159a0760eb4f784a0cd AS builder

WORKDIR /build

# Copy module manifests first for better layer caching.
COPY go.mod go.sum* ./
RUN go mod download

# Copy source and build a fully static binary so the distroless final stage
# does not need libc. CGO disabled keeps it pure-Go and reproducible.
COPY . .

ARG COMMIT=unknown
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w -X main.commit=${COMMIT}" \
      -o /out/briihass \
      ./cmd/briihass

# ── Runtime ───────────────────────────────────────────────────────────────────
# distroless/static includes CA certificates + /etc/passwd with nonroot user
# (uid 65532) but no shell, no libc, no package manager.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5

COPY --from=builder /out/briihass /usr/local/bin/briihass

# 8080: ingest + heartbeat + health (expose via your ingress/reverse proxy)
# 8081: Prometheus metrics (keep internal-only)
EXPOSE 8080 8081

USER nonroot:nonroot

ENTRYPOINT ["/usr/local/bin/briihass"]
