# syntax=docker/dockerfile:1
#
# Multi-stage image of golog-server (docs/operations.md):
#   1. node    builds the React UI and writes it into server/web/dist;
#   2. golang  builds one static binary with the UI embedded (go:embed);
#   3. alpine  runs it as a non-root user with a healthcheck.
#
# Build from the repository root:
#   docker build -f deploy/Dockerfile -t golog-server:dev .
ARG NODE_VERSION=24
ARG GO_VERSION=1.26
ARG ALPINE_VERSION=3.20

FROM node:${NODE_VERSION}-alpine AS web
# URL prefix the UI is built for; must match http.base_path of the server
# (docs/operations.md §2.4). Build with e.g.
#   docker build --build-arg GOLOG_WEB_BASE=/gologs/ ...
ARG GOLOG_WEB_BASE=/
WORKDIR /src/web
# Install dependencies from the lock file first, so source edits do not
# invalidate the npm layer. Only the files the build needs are copied (the host
# node_modules and a stale dist must not enter the context).
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/tsconfig.json web/tsconfig.build.json web/vite.config.ts web/index.html web/eslint.config.js ./
COPY web/src ./src
# The Go server embeds the UI from server/web/dist.
RUN GOLOG_WEB_OUTDIR=/out/web/dist GOLOG_WEB_BASE=${GOLOG_WEB_BASE} npm run build

FROM golang:${GO_VERSION}-alpine AS build
RUN apk add --no-cache ca-certificates git
# Module proxy, overridable for restricted networks, e.g.
#   docker build --build-arg GOPROXY=https://goproxy.cn,direct ...
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src/server
COPY server/go.mod server/go.sum ./
RUN go mod download
COPY server/ ./
COPY --from=web /out/web/dist /src/server/web/dist
ARG VERSION=dev
# CGO is not needed: pure Go + the pure-Go MySQL driver.
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
    -o /out/golog-server ./cmd/golog-server

FROM alpine:${ALPINE_VERSION} AS runtime
# ca-certificates for S3 TLS, tzdata for bucket_tz (Asia/Shanghai), wget for the
# healthcheck (busybox is already present, wget is explicit for clarity).
RUN apk add --no-cache ca-certificates tzdata wget \
 && addgroup -S -g 10001 golog \
 && adduser -S -D -H -u 10001 -G golog golog

COPY --from=build /out/golog-server /usr/local/bin/golog-server
# The configuration is mounted at runtime; nothing secret is baked into the image.
ENV GOLOG_CONFIG=/etc/golog/golog.yaml
WORKDIR /
USER 10001:10001
EXPOSE 8080
# Healthcheck path; override it when http.base_path is set, e.g.
#   -e GOLOG_HEALTHCHECK_PATH=/gologs/healthz
ENV GOLOG_HEALTHCHECK_PATH=/healthz
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD wget -q -O /dev/null "http://127.0.0.1:8080${GOLOG_HEALTHCHECK_PATH}" || exit 1
ENTRYPOINT ["/usr/local/bin/golog-server"]
CMD ["--config", "/etc/golog/golog.yaml"]
