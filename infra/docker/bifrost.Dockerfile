# Bifrost with the token-cap plugin (infra/bifrost). The released image's binary is statically
# linked and cannot load Go plugins, so the gateway and the plugin are built here from the pinned
# release, with one toolchain and one module graph. Build from the repository root:
#   docker build -f infra/docker/bifrost.Dockerfile -t docker.io/microwave1005/credit-bifrost:0.1.0 .
# Version: versions.yaml (agents.bifrost). Upgrading: infra/bifrost/README.md.
FROM golang:1.27.4-bookworm AS build
ARG BIFROST_VERSION=2.9.2
# The commit of the github.com/maximhq/bifrost tag transports/v2.9.2.
ARG BIFROST_COMMIT=8dd4e5ce78e8571546a0020561ae66b141cc4ceb
WORKDIR /src
RUN git init -q . \
    && git fetch -q --depth 1 https://github.com/maximhq/bifrost.git "$BIFROST_COMMIT" \
    && git checkout -q FETCH_HEAD \
    && test "$(cat transports/version)" = "$BIFROST_VERSION"
# Upstream only logs a plugin that fails to load and then serves without it.
COPY infra/bifrost/fatal-plugin-load.patch /tmp/
RUN git apply /tmp/fatal-plugin-load.patch
WORKDIR /src/transports
ENV CGO_ENABLED=1 GOWORK=off GOTOOLCHAIN=local
RUN go mod download
# The plugin is built inside the gateway's module, so both use exactly its dependency versions.
COPY infra/bifrost/tokencap/main.go infra/bifrost/tokencap/main_test.go tokencap/
# Headless: the server embeds bifrost-http/ui, which gets one placeholder page instead of the console.
RUN mkdir -p bifrost-http/ui && echo 'This build has no web console.' > bifrost-http/ui/index.html \
    && go build -trimpath -ldflags="-s -w -X main.Version=v${BIFROST_VERSION}" -o /out/main ./bifrost-http \
    && go test -trimpath ./tokencap \
    && go build -trimpath -ldflags="-s -w" -buildmode=plugin -o /out/tokencap.so ./tokencap

FROM busybox:1.37.0-musl AS busybox

# Debian, not Alpine: the tests copy the binary and the plugin out and run them on glibc hosts.
FROM debian:bookworm-slim
RUN useradd --uid 1000 --create-home --shell /usr/sbin/nologin bifrost \
    && install -d -o 1000 -g 1000 /app/data
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
# Health checks call wget; the static busybox binary is it, with no package to install.
COPY --from=busybox /bin/busybox /usr/bin/wget
WORKDIR /app
COPY --from=build /out/main /app/main
COPY --from=build /out/tokencap.so /app/plugins/tokencap.so
COPY --from=build --chmod=755 /src/transports/docker-entrypoint.sh /app/docker-entrypoint.sh
COPY --from=build /src/LICENSE /app/LICENSE
ENV APP_PORT=8080 APP_HOST=0.0.0.0 APP_DIR=/app/data LOG_LEVEL=info LOG_STYLE=json
USER 1000
EXPOSE 8080
ENTRYPOINT ["/app/docker-entrypoint.sh"]
CMD ["/app/main"]
