<div align="center">

<img src="docs/logo.png" width="150" alt="vibe-proxy logo" />

# vibe-proxy

**Route your Mistral API usage to the $150/mo Vibe & Studio quota — with a 0.4 MB local proxy.**

[![release](https://img.shields.io/github/v/release/aaxyat/vibe-proxy?style=flat-square&color=FF7000)](https://github.com/aaxyat/vibe-proxy/releases)
[![downloads](assets/downloads.svg)](https://github.com/aaxyat/vibe-proxy/releases)
[![license](https://img.shields.io/badge/license-MIT-black?style=flat-square)](LICENSE)
[![memory](https://img.shields.io/badge/idle_memory-0.4_MB-2EA043?style=flat-square)](#built-tiny-on-purpose)

[Quickstart](#quickstart) · [Docker](#docker) · [Commands](#commands) · [Routes](#routes) · [Routers](docs/routers.md) · [Providers](docs/providers.md) · [Caveats](#caveats) · [한국어](docs/README.ko.md)

</div>

---

## The problem

A Mistral plan with Vibe (Pro / Education / Team) comes with **two separate monthly allowances**:

| Allowance | Monthly size | What burns it by default |
|---|---|---|
| API credits | **$15** | any plain API call (`api.mistral.ai`) |
| Vibe & Studio usage | **$150** | the official Vibe CLI / IDE / web |

Point your own tools — OpenCode, agents, scripts — at `api.mistral.ai` and every token chews through the small $15 bucket. The official Vibe CLI gets the $150 bucket by sending `metadata.call_source = "vibe_code"` on its chat completions. **vibe-proxy adds that field for you, transparently, to every request that passes through it.**

![your app → vibe-proxy (127.0.0.1:8788) → api.mistral.ai](docs/flow.png)

## Quickstart

```bash
# downloads the binary, asks for your Mistral Vibe API key,
# and on Linux installs a systemd user service
curl -sSf https://raw.githubusercontent.com/aaxyat/vibe-proxy/main/install.sh | bash
```

Get a key at [chat.mistral.ai/code/extensions](https://chat.mistral.ai/code/extensions) → **Vibe API 키** → **API 키 생성** (any plan works: Free, Pro, Education, Team); the installer prompts for it, or set it later with `vibe-proxy login`. macOS has no systemd — the installer skips the service, so start the proxy with `vibe-proxy run` in a terminal.

```bash
curl http://127.0.0.1:8788/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"mistral-large-4-0","messages":[{"role":"user","content":"hi"}]}'
```

No key in the request? The proxy attaches the one you stored. Bring your own `Authorization` header and it passes through untouched.

**OpenCode** — add one line to `~/.config/opencode/opencode.json`:

```jsonc
{
  "providers": {
    "mistral": {
      "settings": { "baseURL": "http://127.0.0.1:8788/v1" }
    }
  }
}
```

**Other clients** — base URL `http://127.0.0.1:8788/v1`, model names `mistral-large-4-0`, `mistral-medium-latest`, `zai-glm-5-3`, … If your tool wants a key, paste your Vibe API key; it rides along unchanged.

**Claude Code** — it speaks the Anthropic Messages API, so use the `/claude` route:

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:8788/claude
export ANTHROPIC_API_KEY=<your Mistral Vibe key>
claude
```

**Any supported agent, no config editing** — `vibe-proxy provider` detects Claude Code, Codex, OpenCode, pi, Goose, Hermes, OpenClaw and DSH, shows the Mistral models with the reasoning levels each one accepts, and writes the agent's config for you (previous file kept as `.bak-vibe-proxy-<timestamp>`) → [docs/providers.md](docs/providers.md)

## Docker

Multi-arch images (`linux/amd64`, `linux/arm64`) are published to `ghcr.io/aaxyat/vibe-proxy` — `latest`, `X.Y.Z` and `X.Y` from releases, `edge` from `main`. Each is about 5 MB: a static binary on [distroless](https://github.com/GoogleContainerTools/distroless), non-root, no shell inside.

```bash
git clone https://github.com/aaxyat/vibe-proxy && cd vibe-proxy
docker compose run --rm vibe-proxy login   # once — the key lands in the volume
docker compose up -d                       # listens on 127.0.0.1:8788
```

**Publish on loopback unless you trust the network** — the proxy attaches the stored key to any request that has no `Authorization` header, so anyone who can reach the port can spend your quota. Plain `docker run`, Kubernetes, building it yourself → [docs/docker.md](docs/docker.md)

## Commands

| Command | What it does |
|---|---|
| `vibe-proxy install` | install as a systemd **user** service and start it (boot-persistent, Linux only). Safe to re-run |
| `vibe-proxy run` | run in the foreground (the default action; what systemd runs) |
| `vibe-proxy login` | store your Vibe API key (`~/.config/vibe-proxy/key`, mode 600) |
| `vibe-proxy provider` | **set up your agents** — menu: pick an agent, pick a model, done. `provider list` prints the table, `provider <agent> <model> [level]` sets one directly, `provider refresh` re-probes, `provider restore <agent>` undoes one, `provider effort <model> <level\|off>` sets the model's default reasoning level → [docs/providers.md](docs/providers.md) |
| `vibe-proxy on` / `off` | start / stop the service. **`off` also puts every agent `provider` configured back on its previous provider**; `on` switches them back to vibe-proxy |
| `vibe-proxy update` | self-update from the latest GitHub release (`SHA256SUMS` + smoke-test + `.prev` backup) with zero-downtime `SIGUSR1` reload (or systemd restart); `--check`, `--force`, `rollback`, `auto [on\|off\|notify\|status]`, `interval <dur>` |
| `vibe-proxy state` | version, service, memory, listener, key, auto-update status, paths, last log lines |
| `vibe-proxy uninstall` / `purge` | remove the service (keeps key and binary) / remove everything, including the binary and `.prev` backup |
| `vibe-proxy health` | exit 0 if the proxy accepts connections on `127.0.0.1:$PORT`, else 1 (the container healthcheck) |

`install` and `run` take `--host` (default `127.0.0.1`) and `--port` (default `8788`), e.g. `vibe-proxy install --host 0.0.0.0` for LAN/Tailscale use. Logs: `journalctl --user -u vibe-proxy -f` (Linux). Running proxies also check for releases automatically every 6h (`VIBE_PROXY_AUTO_UPDATE=auto|notify|off`, `VIBE_PROXY_UPDATE_INTERVAL=6h`, `VIBE_PROXY_UPDATE_DRAIN_SECS=30`), verify `SHA256SUMS` + `--version` (and `install.sh` verifies release tarballs too), drain active connections before swapping over an inherited listener fd (`execve`), and auto-roll back to `.prev` if a new release fails twice within 300s (without staying healthy across its 10s boot window — systemd auto-restarts on Linux; on macOS/foreground runs, restarting triggers the rollback or run `vibe-proxy update rollback`).

## Routes

| Base URL | For | What the proxy does |
|---|---|---|
| `http://127.0.0.1:8788/v1` | OpenCode, anything that accepts Mistral's native format | injects `metadata.call_source = "vibe_code"` into `POST …/chat/completions` and matches the official Vibe CLI's headers and metadata, so upstream it looks like the official client |
| `…/openai/v1` | strict OpenAI clients (e.g. Grok CLI) | additionally flattens responses to the standard OpenAI shape (`content` string + `reasoning_content`) and strips fields Mistral rejects with `422 extra_forbidden` |
| `…/claude` | Claude Code, Anthropic SDK, OpenCode's `anthropic` provider | translates Anthropic Messages API ↔ Mistral chat/completions both ways, streaming included; `claude-*` model names map to Mistral models |
| `…/codex/v1` | Codex CLI | passes through to Mistral's native Responses API, drops the built-in tools Mistral rejects, fits `reasoning.effort` to what the model accepts |

On every route: your stored key is attached only when the request has no `Authorization` header, responses stream unbuffered (SSE works), malformed bodies pass through untouched, and everything that isn't a chat completion is forwarded byte-for-byte. Translation tables and the exact upstream request shape: [docs/routes.md](docs/routes.md).

## Routers

Running **OmniRoute**, **9router** or another OpenAI-compatible gateway? Add vibe-proxy as a custom provider node — prefix `vibe`, base URL `http://127.0.0.1:8788/openai/v1` — and models become `vibe/mistral-large-4-0`. `reasoning_effort` is clamped to what each model really accepts (`xhigh` → `high`, `none` → the lowest supported level) instead of failing with `400`, and cache data passes through both ways: `prompt_cache_key` to Mistral, `usage.prompt_tokens_details.cached_tokens` back to the router. Setup for both routers, and the reverse wiring with `VIBE_PROXY_UPSTREAM`: [docs/routers.md](docs/routers.md).

## Does it work?

Measured on an Education (student Pro) plan, same API key, same model (`mistral-large-4-0`), reading the plan page after each call:

| Request | API $15 bucket | Vibe & Studio $150 bucket |
|---|---|---|
| direct to `api.mistral.ai` | $0.09 → **$0.13** ↑ | $0.35 (flat) |
| through vibe-proxy | $0.13 (flat) | $0.35 → **$0.59** ↑ |

Buckets reset on the 1st of each month. The injection logic is verified case-by-case against a reference implementation with [rust-anything](https://github.com/erkamyaman/rust-anything) — **299/299 recorded cases** (285 auto-generated edge cases: broken JSON, unicode paths, array bodies, non-JSON bodies, header traps).

## Built tiny on purpose

No async runtime, no web framework — `std` sockets, `rustls`, `serde_json`. Thread-per-connection with 256 KB stacks, one TLS connection per request, hand-rolled HTTP/1.1 framing. The whole thing is one [`src/main.rs`](src/main.rs) you can read in a sitting.

| | |
|---|---|
| memory (systemd cgroup) | **0.4 MB** idle at start · ≈ 1.6 MB after traffic · 2.8 MB peak measured under streaming requests |
| binary size | ~1.5 MB |
| idle threads | 1 |
| dependencies | 3 crates |

## Caveats

- The quota routing relies on **undocumented behavior observed on 2026-11-30**. Mistral can change or restrict it at any time — if your usage lands in the wrong bucket, check the [plan page](https://admin.mistral.ai/subscription), and open an issue.
- You need a Mistral plan that includes Vibe for the $150 bucket to exist. On the Free plan there is nothing to route.
- When the Vibe & Studio bucket is exhausted, calls stop until the next month **if pay-as-you-go is off** — same as the official Vibe CLI.
- This project is not affiliated with Mistral AI.

## License

[MIT](LICENSE)
