# Running vibe-proxy in a container

Multi-arch images (`linux/amd64`, `linux/arm64`) are published to `ghcr.io/aaxyat/vibe-proxy`: `latest`, `X.Y.Z` and `X.Y` from releases, `edge` from `main`. Each image is about 5 MB — a static musl binary on [distroless](https://github.com/GoogleContainerTools/distroless) `static-debian13`, running as a non-root user (uid 65532), with no shell inside.

## Store the key, then start

The image keeps its state under `/config`: the key that `login` writes, and the model cache (`models.json`). Give it a volume and log in once, the same way as on a host — the key never goes through an env var:

```bash
docker volume create vibe-proxy-config

docker run --rm -it -v vibe-proxy-config:/config \
  ghcr.io/aaxyat/vibe-proxy:latest login

docker run -d --name vibe-proxy --restart unless-stopped \
  -p 127.0.0.1:8788:8788 -v vibe-proxy-config:/config \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  ghcr.io/aaxyat/vibe-proxy:latest
```

Or with the bundled [`compose.yaml`](../compose.yaml), which applies the same hardening with a named volume:

```bash
docker pull ghcr.io/aaxyat/vibe-proxy:latest   # without it, compose builds the image itself
docker compose run --rm vibe-proxy login          # once
docker compose up -d
```

`login` reads the key from the terminal (input hidden); for non-interactive use, pass it in `VIBE_PROXY_API_KEY` or with `--key`. Running `login` again rotates the key without a restart — the proxy reads the key file per request. Skip it entirely and every client has to send its own `Authorization` header.

**Kubernetes:** mount the key as a Secret and point `VIBE_PROXY_KEY_FILE` at it (e.g. `/run/secrets/vibe_api_key`). The container runs as uid 65532, so the file has to be readable by that user.

## Keep the port on loopback

The proxy attaches the stored key to any request that has no `Authorization` header, so anyone who can reach the port can spend your quota. Publish it on loopback (`127.0.0.1:8788:8788`) unless you trust the network. If you need to expose it, either leave the key out (each client then sends its own key) or put it behind authentication.

## Configuration

- Inside the container the proxy listens on `0.0.0.0:8788`; control who can reach it with the published port.
- Configuration uses the same env vars as the binary (`PORT`, `VIBE_PROXY_UPSTREAM`, `VIBE_PROXY_CLAUDE_MODEL`, …).
- Background self-update disables itself automatically inside containers (`/.dockerenv`, `/run/.containerenv`, or `KUBERNETES_SERVICE_HOST` — update by pulling the new image instead), and `SIGTERM` / `SIGINT` drains active connections cleanly within Docker's stop window.
- The host-side commands (`install`, `update`, `provider`, `on`/`off`) manage systemd, host binaries, and your local agent configs, so they don't apply inside a container. To point your agents at the container, run `vibe-proxy provider` from a host install, or set the base URLs by hand as shown under [Routes](../README.md#routes).
- `vibe-proxy health` is the image's healthcheck: exit 0 when the proxy accepts connections on `127.0.0.1:$PORT`.

## Build it yourself

```bash
docker build -t vibe-proxy .
docker buildx build --platform linux/arm64 --load -t vibe-proxy:arm64 .   # the other architecture, cross-compiled, no QEMU
docker buildx build --platform linux/amd64,linux/arm64 --push -t <registry>/vibe-proxy:<tag> .   # both at once: goes straight to a registry
```

`.github/workflows/docker.yml` builds and publishes the image: `edge` on every push to `main`, the release tags on `v*`.
