# syntax=docker/dockerfile:1

# vibe-proxy container image.
#
# Built as a fully static musl binary, so the runtime image needs no libc
# (distroless/static: no shell or package manager, non-root by default). TLS roots
# are compiled in (webpki-roots), so the image needs no CA bundle either.
#
# Multi-arch builds cross-compile on the build host with tonistiigi/xx (no QEMU).
# One platform loads into the local image store:
#   docker buildx build --platform linux/arm64 --load -t vibe-proxy:arm64 .
# Both platforms at once need a registry (or the containerd image store):
#   docker buildx build --platform linux/amd64,linux/arm64 --push -t <registry>/vibe-proxy:<tag> .

ARG RUST_VERSION=1.100
ARG ALPINE_VERSION=3.24
ARG XX_VERSION=1.6.1

FROM --platform=$BUILDPLATFORM tonistiigi/xx:${XX_VERSION} AS xx

# ---------------------------------------------------------------------------
# build: runs on the build host's arch, targets $TARGETPLATFORM
# ---------------------------------------------------------------------------
FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-alpine${ALPINE_VERSION} AS build
COPY --from=xx / /
# clang/lld cross-compile ring's C/asm parts; the target's musl-dev and gcc
# provide its sysroot (crt objects, libgcc).
RUN apk add --no-cache clang lld
ARG TARGETPLATFORM
RUN xx-apk add --no-cache musl-dev gcc
WORKDIR /src
# Source comes in through bind mounts and the registry and target dir through cache
# mounts, so a source change reuses downloaded crates and compiled dependencies. The
# binary is copied out of the cache mount within the same RUN step.
RUN --mount=type=bind,source=Cargo.toml,target=Cargo.toml \
    --mount=type=bind,source=Cargo.lock,target=Cargo.lock \
    --mount=type=bind,source=src,target=src \
    --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git/db,sharing=locked \
    --mount=type=cache,target=/src/target,id=vibe-proxy-target-$TARGETPLATFORM \
    xx-cargo build --release --locked --target-dir /src/target \
    && bin="/src/target/$(xx-cargo --print-target-triple)/release/vibe-proxy" \
    && xx-verify --static "$bin" \
    && cp "$bin" /vibe-proxy

# An empty /config, chowned on COPY below, so a fresh named volume initializes
# as 65532-owned and `login` can write into it.
RUN mkdir /config

# ---------------------------------------------------------------------------
# runtime
# ---------------------------------------------------------------------------
FROM gcr.io/distroless/static-debian13:nonroot AS runtime

LABEL org.opencontainers.image.title="vibe-proxy" \
      org.opencontainers.image.description="Route Mistral API usage to your Vibe & Studio monthly quota" \
      org.opencontainers.image.source="https://github.com/aaxyat/vibe-proxy" \
      org.opencontainers.image.licenses="MIT"

COPY --from=build --chmod=0555 /vibe-proxy /usr/local/bin/vibe-proxy
COPY --from=build --chown=65532:65532 /config /config

# Listen on every interface inside the container. Control who can reach it with
# the published port, e.g. -p 127.0.0.1:8788:8788.
# The key and the model cache live under /config: give it a volume and run
# `login` once. To mount the key as a file instead (e.g. a Kubernetes Secret),
# set VIBE_PROXY_KEY_FILE.
ENV VIBE_PROXY_HOST=0.0.0.0 \
    PORT=8788 \
    XDG_CONFIG_HOME=/config

# 65532 = the "nonroot" user of distroless (numeric, so runAsNonRoot can verify it)
USER 65532:65532
EXPOSE 8788

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["vibe-proxy", "health"]

ENTRYPOINT ["vibe-proxy"]
CMD ["run"]
