<div align="center">

<img src="docs/logo.png" width="150" alt="vibe-proxy logo" />

# vibe-proxy

**Route your Mistral API usage to the $150/mo Vibe & Studio quota — with a 0.4 MB local proxy.**

[![release](https://img.shields.io/github/v/release/pinion05/vibe-proxy?style=flat-square&color=FF7000)](https://github.com/pinion05/vibe-proxy/releases)
[![license](https://img.shields.io/badge/license-MIT-black?style=flat-square)](LICENSE)
[![made with](https://img.shields.io/badge/built_with-std%20%C2%B7%20rustls%20%C2%B7%20serde__json-orange?style=flat-square)](Cargo.toml)
[![memory](https://img.shields.io/badge/idle_memory-0.4_MB-2EA043?style=flat-square)](#built-tiny-on-purpose)
[![verified](https://img.shields.io/badge/behavior_check-299%2F299_cases-8957E5?style=flat-square)](#does-it-work)

[Quickstart](#quickstart) · [Commands](#commands) · [How it works](#how-it-works) · [Caveats](#caveats) · [한국어](#한국어-빠른-시작)

</div>

---

## The problem

A Mistral plan with Vibe (Pro / Education / Team) gives you **two separate monthly allowances**, and they are not equal:

| Allowance | Monthly size | What burns it by default |
|---|---|---|
| API credits | **$15** | any plain API call (`api.mistral.ai`) |
| Vibe & Studio usage | **$150** | the official Vibe CLI / IDE / web |

Run your own tools — OpenCode, agents, scripts — against `api.mistral.ai` and every token chews through the small $15 bucket. The $150 bucket stays untouched.

The fix is one JSON field. The official Vibe CLI sends `metadata.call_source = "vibe_code"` on its chat completions; requests carrying it are billed to the Vibe & Studio allowance. **vibe-proxy adds that field for you, transparently, to every request that passes through it** — so any client can use the same allowance your Vibe subscription already includes.

```
            ┌─────────────────────────────────────────────┐
 your app ─▶│ vibe-proxy (127.0.0.1:8788)                 │──▶ api.mistral.ai
            │  • chat/completions POST:                  │
            │      injects metadata.call_source=          │
            │      "vibe_code"   →  bills the $150 quota  │
            │  • everything else: passed through,         │
            │    streamed (SSE included)                   │
            └─────────────────────────────────────────────┘
```

## Quickstart

```bash
# 1) install — downloads the binary, asks for your Mistral Vibe API key
#    (input hidden) and, on Linux, installs the systemd service
curl -sSf https://raw.githubusercontent.com/pinion05/vibe-proxy/main/install.sh | bash
```

Get a key once at [chat.mistral.ai/code/extensions](https://chat.mistral.ai/code/extensions) → **Vibe API 키** → **API 키 생성** (any plan works: Free, Pro, Education, Team). The installer prompts for it at the end; you can also set it later with `vibe-proxy login`.

Linux (x86_64 & arm64) installs a systemd **user** service, so the proxy survives reboots. macOS (Apple Silicon & Intel) has no systemd — the installer skips the service and you start the proxy in a terminal instead: `vibe-proxy run`. Everything else (key, routes, `provider`, `update`) works the same.

```bash
# 3) point anything OpenAI-compatible at the proxy
curl http://127.0.0.1:8788/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"mistral-large-4-0","messages":[{"role":"user","content":"hi"}]}'
```

No key in the request? The proxy attaches the one you stored. Bring your own `Authorization` header and it is passed through untouched.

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

**Other clients** — use `http://127.0.0.1:8788/v1` as the base URL and `mistral-large-4-0`, `mistral-medium-latest`, `zai-glm-5-3`, … as model names. If your tool wants a key, paste your Vibe API key; it rides along unchanged.

**Claude Code** — it speaks the Anthropic Messages API, so point it at the `/claude` route:

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:8788/claude
export ANTHROPIC_API_KEY=<your Mistral Vibe key>   # sent as x-api-key → forwarded as Bearer
claude
```

`claude-*` model names are mapped to Mistral models for you (`mistral-large-4-0`, `claude-*haiku*` → `mistral-medium-latest`); see [`/claude` compat route](#claude-compat-route-v018).

## Commands

| Command | What it does |
|---|---|
| `vibe-proxy install` | install as a systemd **user** service and start it (boot-persistent). Linux only — on macOS there is no service; run `vibe-proxy run` in a terminal instead. Safe to re-run: an existing install keeps its `--host`/`--port`, and the service restarts on the new binary |
| `vibe-proxy update` | self-update from the latest GitHub release and restart the service |
| `vibe-proxy on` / `off` | start / stop the service. **`off` also puts every agent that `provider` configured back on its previous provider** (Claude Code → its old `ANTHROPIC_BASE_URL`, OpenCode → its old default model, …); `on` switches them back to vibe-proxy. `uninstall`/`purge` restore too |
| `vibe-proxy state` | full state: version, service, memory, listener, key, paths, last log lines |
| `vibe-proxy login` | store your Vibe API key (`~/.config/vibe-proxy/key`, mode 600) |
| `vibe-proxy provider` | **set up your agents**: detects Claude Code, Codex, OpenCode, pi, Goose, Hermes, OpenClaw and DSH on this machine, lists the Mistral models **with the reasoning levels each one accepts** (probed once, cached), lets you arrow-pick a model, and writes each agent's config (previous file kept as `.bak-vibe-proxy-<timestamp>`). Every level the model accepts is written as OpenCode `variants` / pi `thinkingLevelMap` / DSH `reasoningEfforts` / Codex catalog levels, so you switch level inside the agent. **Models accumulate in every agent's model picker** — pick several and they all stay listed. `provider list` prints the table without the menu, `provider <agent> <model> [level]` sets one directly, `provider refresh` re-probes |
| `vibe-proxy uninstall` | remove the service (keeps your key and the binary) |
| `vibe-proxy purge` | remove everything: service, key, config dir and the binary itself |
| `vibe-proxy run` | run in the foreground (what systemd runs; also the default action) |

Updating: re-run the install command (the one-liner above) — it replaces the binary atomically, keeps your key and settings, and restarts the service. `vibe-proxy update` does the same without the shell.

Flags: `install` and `run` accept `--host` (default `127.0.0.1`) and `--port` (default `8788`). `install` writes the choices into the unit file, e.g. `vibe-proxy install --host 0.0.0.0` for LAN/Tailscale use.

Service logs: `journalctl --user -u vibe-proxy -f` (Linux)

## How it works

For every request that passes through:

- **`POST … /chat/completions` with a JSON-object body** — merges the Vibe CLI's `metadata` into the body (your own `metadata` fields are preserved), sets the CLI's `User-Agent`/`Accept`, then forwards it. See [Same shape as the official CLI](#same-shape-as-the-official-cli).
- **Everything else** — forwarded byte-for-byte (method, path, query, headers).
- **Responses** — streamed through unbuffered (chunked transfer), so SSE streaming works.
- **Your key** — never stored by the proxy unless you opt in via `login`; even then it is only attached when your request has no `Authorization` header, and it never leaves your machine except toward `api.mistral.ai`.
- **Malformed bodies** (broken JSON, non-standard constants such as `NaN`/`Infinity`, out-of-range integers) are passed through untouched rather than rewritten — the proxy never makes a request *more* broken than the client sent.

#### Same shape as the official CLI

The proxy rides the Vibe quota on the client's behalf, so upstream it looks like the official client. Read off the installed `vibe` 3.1.5 (`mistralai` SDK 3.5.0, Speakeasy-generated) source — `vibe/utils/http.py`, `core/telemetry/build_metadata.py`, `mistralai_vibe_local_harness/vibe/adapters/mistral.py`:

| | official Vibe CLI | vibe-proxy |
|---|---|---|
| `User-Agent` | `mistral-client-python/Mistral-Vibe/<version>` | same — version detected from the installed `vibe --version` (override: `VIBE_PROXY_VIBE_VERSION`), falls back to 3.1.5 |
| `Accept` | `text/event-stream` when streaming, else `application/json` | same (from the request's `stream` flag) |
| `metadata.call_source` | `"vibe_code"` | same |
| `metadata.call_type` | `main_call` for a turn's first call, `secondary_call` for tool iterations / compaction | `secondary_call` when the last message is a tool result, else `main_call` |
| `metadata.host_kind`, `version`, `os`, `arch`, `os_version`, `agent_entrypoint`, `agent_version`, `client_name` (`vibe_client`), `client_version` | the CLI's own values | the proxy host's values, same version string, `agent_entrypoint: cli` |
| `metadata.session_id`, `message_id` | the CLI's session / current user-message ids | deterministic ids hashed from the first / last user message text — stable within a conversation |
| everything else (model, messages, tools, sampling) | — | the client's, unchanged |

Applied on every route where metadata is injected (`/v1`, `/openai`, `/claude`, `/codex`); other paths (e.g. `/v1/models`) pass through with the client's own headers.

Non-goals: no config files, no telemetry, no async runtime. The whole thing is one [`src/main.rs`](src/main.rs) you can read in a sitting.

### `/openai` compat route (v0.1.6+)

Mistral's API returns assistant `content` as an **array of parts** (`{"type":"thinking"…}`, `{"type":"text"…}`). OpenCode handles that fine; stricter OpenAI clients (e.g. **Grok CLI**) expect a plain string and crash with a serialization error.

Prefix the path with `/openai` and the proxy flattens responses back to the standard shape — `content: "…"` plus thinking text moved into `reasoning_content` — for both streaming and non-streaming:

```
base_url = "http://127.0.0.1:8788/openai/v1"   # instead of …/v1
```

It also strips fields Mistral forbids from echoing back (`model_id`, `reasoning_content` in request `messages` — Mistral answers `422 extra_forbidden` to its own round-tripped fields, which is exactly what a verbatim client like Grok CLI sends on turn 2+), and the OpenAI-only top-level fields strict clients send by default (`store`, `user`, `seed`, `web_search_options`, `safety_identifier`; `max_completion_tokens` is renamed to `max_tokens`).

Everything else is identical (key injection, `vibe_code` billing, byte-for-byte paths). The plain `/v1` route is untouched — clients that understand Mistral's native format keep getting it.

### `/claude` compat route (v0.1.8+)

Anthropic-API clients — **Claude Code**, the Anthropic SDK, OpenCode's `anthropic` provider — talk in Messages API, not chat/completions. Prefix the path with `/claude` and the proxy translates both ways:

```
base_url = "http://127.0.0.1:8788/claude"   # → …/claude/v1/messages
```

| Anthropic request | → Mistral |
|---|---|
| `system`, text `messages` | `system` / `user` / `assistant` messages |
| `tool_use` / `tool_result` blocks | `tool_calls` / `role:"tool"` messages |
| `tools[].input_schema`, `tool_choice` (`any` → `required`, `{"type":"tool"}` → named function) | OpenAI `tools` / `tool_choice` |
| `image` blocks (base64 or URL) | `image_url` parts (data URL) |
| `stop_sequences`, `temperature`, `top_p`, `top_k`, `max_tokens`, `stream` | same names / `stop` |
| `thinking` blocks in history, `metadata.user_id`, `anthropic-*` headers, `cache_control` | dropped — Mistral rejects them (`422 extra_forbidden`) |
| `x-api-key` header | `Authorization: Bearer …` (the stored key is used only if neither is present) |

| Mistral response | → Anthropic |
|---|---|
| text / `thinking` content parts | `text` / `thinking` content blocks (thinking gets a placeholder `signature`) |
| `tool_calls` | `tool_use` block, `stop_reason: "tool_use"`, `input` parsed from the arguments JSON |
| SSE stream (requested with `include_usage`) | `message_start → content_block_start/delta/stop … → message_delta → message_stop` |
| `finish_reason` | `end_turn` / `max_tokens` / `refusal` / `tool_use` |
| errors | `{"type":"error","error":{"type":"authentication_error"\|…,"message":…}}` with the upstream status |

Model names: `claude-*` is mapped to a Mistral model — `mistral-large-4-0` by default, `mistral-medium-latest` for `claude-*haiku*` (Claude Code's background tasks). Override in the service environment with `VIBE_PROXY_CLAUDE_MODEL` / `VIBE_PROXY_CLAUDE_FAST_MODEL`, or name a Mistral model directly (`ANTHROPIC_MODEL=mistral-medium-latest`) — anything not starting with `claude` passes through untouched.

`POST …/v1/messages/count_tokens` (Claude Code calls it to decide when to compact) is answered locally with an estimate — no upstream call. In streaming, `message_start` carries that estimate and `message_delta` the exact counts from Mistral's `usage`. Other paths under `/claude` (e.g. `/claude/v1/models`) pass through like `/openai`.

### `/codex` compat route (v0.1.9+)

Codex CLI only speaks the OpenAI **Responses API** (`wire_api = "responses"` since 0.17x), and Mistral serves one natively at `/v1/responses` — so the proxy mostly passes through. Prefix the path with `/codex` and it: merges `metadata.call_source = "vibe_code"` (Mistral accepts it on `/responses`), drops built-in tools Codex sends that Mistral rejects with `400 code 3051` (`web_search`, `namespace`, … — only client-executed `function` tools survive), and fits `reasoning.effort` to the model: Mistral refuses Codex's `xhigh`/`minimal` on most models, so the proxy looks the model up in the cache `vibe-proxy provider` builds (below) and sends the requested level if the model takes it, otherwise the nearest lower one (`xhigh` → `high`, `minimal` → `none`); models with no reasoning or not in the cache get no effort at all. No `env_key` needed: without one Codex sends no Authorization header and the proxy attaches the stored key.

### `vibe-proxy provider` — set up your agents (v0.1.9+)

```bash
vibe-proxy provider            # menu (needs a terminal)
vibe-proxy provider list       # what's installed, what's configured, the models
vibe-proxy provider pi mistral-medium-latest   # no menu, just set it
```

The menu lists the agents it found on the machine (directory **or** binary on `PATH`): **Claude Code, Codex CLI, OpenCode, pi, Goose, Hermes Agent, OpenClaw, DeepSeek Harness (DSH)**. ↑/↓ + Enter picks one, the next screen lists the chat models from Mistral (embeddings/audio filtered out, type to filter), Enter writes the config and returns to the list showing `→ model`.

| Agent | File(s) written | What it sets |
|---|---|---|
| Claude Code | `~/.claude/settings.json` | `model`, `env.ANTHROPIC_BASE_URL` = `…/claude`, `ANTHROPIC_API_KEY` + `ANTHROPIC_AUTH_TOKEN` (both, so a leftover z.ai token never wins), `ANTHROPIC_MODEL`; **models accumulate across the `/model` picker's alias slots** — `ANTHROPIC_DEFAULT_OPUS_MODEL` = latest, `_SONNET_MODEL` = the one before, `_HAIKU_MODEL` = the one before that (shorter lists fall back to the latest), each with a `…_NAME` display label |
| Codex CLI | `~/.codex/config.toml`, `~/.codex/vibe-proxy-models.json` | `model`, `model_provider = "vibe-proxy"`, `[model_providers.vibe-proxy]` with `base_url = …/codex/v1`, `wire_api = "responses"`; **the models accumulate in a catalog file** (`model_catalog_json` points at it) so Codex's `/model` picker lists them with their reasoning levels — Codex's own bundled entries are merged in (`codex debug models`) so built-ins keep working |
| OpenCode | `~/.config/opencode/opencode.json` (JSONC kept byte-for-byte around the edit) | `provider.vibe-proxy` (`@ai-sdk/openai-compatible`, `…/openai/v1`), top-level `model = "vibe-proxy/<id>"`; `reasoning: true` and one `variants` entry per reasoning level (OpenCode shows them as `model#low` / `model#max`), `limit`/`modalities` from the model cache. Applying another model **adds** it to `models` instead of replacing them, so the agent's model picker lists everything you configured |
| pi | `~/.pi/agent/models.json`, `settings.json` | provider `vibe-proxy` (`api: openai-completions`), `defaultProvider`/`defaultModel`; **applying another model adds it to the provider's `models` array** (pi's `/model` picker lists them all) |
| Goose | `~/.config/goose/config.yaml` | `GOOSE_PROVIDER: openai`, `GOOSE_MODEL`, `openai.OPENAI_HOST` (host-only, Goose appends `/v1/chat/completions`), `OPENAI_API_KEY`. Goose has no model-list field; its `/model` command fetches the list from the endpoint, which the proxy serves, so every model is pickable in-session |
| Hermes | `~/.hermes/config.yaml` | `model.default`, `provider: custom`, `base_url`, `api_key`. Hermes discovers models from the endpoint at `/model` time; the config holds the default |
| OpenClaw | `~/.openclaw/openclaw.json` | `models.providers.vibe-proxy`, `agents.defaults.model.primary`, added to the `models` allowlist; **applying another model adds it to the provider's `models` array and the allowlist** |
| DSH | `~/.dsh/profiles/*/cordis.patch.yml` (every profile with an `llm-pi-ai` entry) | `providers.vibe-proxy` block, `agent-default-model` → `provider/model`; **applying another model adds it to the block's `models` list** (each with its `reasoningEfforts`) |

Rules: the stored Vibe key is embedded where the agent refuses to run without one (Claude Code, pi, Goose, Hermes) and omitted where the proxy injects it anyway (Codex, DSH; OpenCode/OpenClaw get it only if one is stored). Existing files are edited in place — JSON via serde, TOML/YAML/DSH line-by-line, OpenCode's JSONC with a comment- and trailing-comma-aware scanner — so everything you had (other providers, projects, MCP servers, permissions) stays. A changed file is first copied to `<file>.bak-vibe-proxy-<UTC timestamp>`; re-running with the same model changes nothing and creates no new backup. Configs point at `http://127.0.0.1:8788` (or the `--host/--port` of your install).

#### Switching back

`vibe-proxy provider` remembers, per agent, what the selection keys pointed at *before* it touched them (`~/.config/vibe-proxy/agents.json`, mode 600): Claude Code's `model` + `env.ANTHROPIC_BASE_URL/API_KEY/AUTH_TOKEN/MODEL` + the `ANTHROPIC_DEFAULT_{OPUS,SONNET,HAIKU}_MODEL(_NAME)` picker slots, Codex `model`/`model_provider`/`model_reasoning_effort`/`model_catalog_json`, OpenCode's default `model`, pi's `defaultProvider`/`defaultModel`, Goose `GOOSE_PROVIDER`/`GOOSE_MODEL`, Hermes' `model.*`, OpenClaw's `agents.defaults.model.primary`, DSH's `agent-default-model`. Keys that didn't exist before are removed again; anything else you changed in the meantime is left alone (it's a key-level restore, not a file restore). The vibe-proxy provider entries — and the accumulated model lists they hold — stay in place so switching back is instant.

```
vibe-proxy off                  # stop the proxy AND restore the agents it configured
vibe-proxy on                   # start it and switch them back to vibe-proxy
vibe-proxy provider restore claude   # just one agent, service untouched
```

`provider list` and the menu show a restored agent as `paused — was → <model> (vibe-proxy on)`. Agents configured by an earlier version (before tracking) are picked up the next time you apply them: if the current selection already points at vibe-proxy, the previous values are recovered from the oldest `.bak-vibe-proxy-*` file.

#### Reasoning levels, per model

Mistral doesn't publish which `reasoning_effort` values each model accepts, but it tells you when you send one it doesn't like: `reasoning_effort xhigh is not supported for this model, supported values: [high, low, …]`. That check happens before inference, so `vibe-proxy provider` **probes every model once** (8 in parallel, ~5 s for 35 models, no tokens billed) and caches the answer in `~/.config/vibe-proxy/models.json` together with the `/v1/models` metadata (context window, vision). The cache is refreshed after 7 days or on demand (`vibe-proxy provider refresh`).

Right now that gives: `mistral-large-4-0` → `low medium high`, `mistral-medium`/`small`/`magistral` and the `vibe-cli` models → `none high`, `zai-glm-5-3` → `low high max`, `glm-5-2`/`deepseek-v4-1` → the full `none … max`, `codestral`/`ministral` → none.

The model list shows these next to each model, and picking a model applies it right away — no separate level screen. Every level the model accepts is written where the agent can express it: OpenCode `variants` (one per level, pickable inside the agent as `provider/model#level`), pi `thinkingLevelMap`, DSH `reasoningEfforts`, Codex's catalog `supported_reasoning_levels`; Claude Code, which cannot send one, gets the level stored in the cache as the model's default and injected by the `/claude` route. Context window and vision from the same cache go into OpenCode's `limit`/`modalities`, pi's `contextWindow`/`input` and Codex's catalog `context_window`.

#### Models accumulate per agent

`vibe-proxy provider <agent> <model>` **adds** the model to the agent instead of replacing the last one — pick several and the agent's own model picker lists them all:

- **OpenCode** — `provider.vibe-proxy.models` map grows (`provider/model#level` in the picker)
- **pi / OpenClaw** — the provider's `models` array grows
- **DSH** — the `vibe-proxy` block's `models` list grows (each entry keeps its `reasoningEfforts`)
- **Codex** — `~/.codex/vibe-proxy-models.json` grows and `model_catalog_json` points at it; the `/model` picker lists your models (with reasoning levels) above Codex's bundled ones. Regenerated from `codex debug models` on every apply, so it tracks Codex upgrades; without a `codex` binary the catalog key is skipped and models still work by name
- **Claude Code** — the `/model` picker's `opus` / `sonnet` / `haiku` rows are the slots: latest model → `opus`, the one before → `sonnet`, the one before that → `haiku` (shorter lists repeat the latest), each row labeled `… (vibe-proxy)`

Goose and Hermes have no model-list field in their configs; their `/model` commands fetch the list from the provider endpoint, which the proxy serves, so every model is pickable there too. The last model you apply is the agent's default in every case.

## Does it work?

Measured on an Education (student Pro) plan, same API key, same model (`mistral-large-4-0`), reading the plan page after each call:

| Request | API $15 bucket | Vibe & Studio $150 bucket |
|---|---|---|
| direct to `api.mistral.ai` | $0.09 → **$0.13** ↑ | $0.35 (flat) |
| through vibe-proxy | $0.13 (flat) | $0.35 → **$0.59** ↑ |

Buckets reset on the 1st of each month. Development of the injection logic was verified case-by-case against a reference implementation with [rust-anything](https://github.com/erkamyaman/rust-anything) — **299/299 recorded cases** (including 285 auto-generated edge cases: broken JSON, unicode paths, array bodies, non-JSON bodies, header traps).

## Built tiny on purpose

No async runtime, no web framework — `std` synchronous sockets, `rustls`, `serde_json`. Thread-per-connection with 256 KB stacks, one TLS connection per request, hand-rolled HTTP/1.1 framing.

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

## 한국어: 빠른 시작

```bash
# 1) 설치 (Linux: systemd 사용자 서비스로 등록 / macOS: 터미널에서 직접 실행)
curl -sSf https://raw.githubusercontent.com/pinion05/vibe-proxy/main/install.sh | bash

# 2) Vibe API 키 저장 (chat.mistral.ai/code/extensions 에서 발급)
#    macOS 에는 systemd 가 없어 서비스 등록을 건너뛴다 — 이후 터미널에서
#    vibe-proxy run 으로 포그라운드 실행(나머지는 Linux 와 동일)
vibe-proxy login

# 3) 클라이언트 base URL 을 http://127.0.0.1:8788/v1 로 지정
#    - 요청에 Authorization 이 없으면 저장한 키를 자동으로 붙인다
#    - chat/completions 에 공식 Vibe CLI 와 같은 metadata(call_source="vibe_code" 등)
#      와 User-Agent 를 넣어서
#      사용량이 월 $15 API 크레딧이 아니라 월 $150 Vibe & Studio 칸에서 차감된다
#    - 일부 클라이언트(grok CLI 등)는 Mistral의 content 파트 배열을 못 받아들이면
#      base URL 을 http://127.0.0.1:8788/openai/v1 로 — 응답을 표준 문자열 형태로
#      재구성해 준다(content 문자열 + reasoning_content)
#    - Claude Code 는 ANTHROPIC_BASE_URL 을 http://127.0.0.1:8788/claude 로 —
#      Anthropic Messages API 를 Mistral chat/completions 로 왕복 번역해 준다
#      (claude-* 모델명은 mistral-large-4-0, haiku 계열은 mistral-medium-latest 로)
# 4) 에이전트 설정은 메뉴 하나로: vibe-proxy provider
#    - Claude Code·Codex·OpenCode·pi·Goose·Hermes·OpenClaw·DSH 를 자동 감지,
#      화살표로 에이전트 → 모델을 고르면 해당 에이전트 설정 파일에 바로 적용
#      (기존 파일은 .bak-vibe-proxy-<시각> 으로 남김)
#    - 모델마다 받는 reasoning level 은 자동으로 프로브해 목록 옆에 보여 주고,
#      전부 variants/thinkingLevelMap 으로 기록 — 레벨은 에이전트 안에서 고른다
#    - 모델은 모든 에이전트에 누적된다 — 여러 모델을 고르면 에이전트 모델 피커에 전부 뜬다
#      (OpenCode models 맵, pi·OpenClaw 배열, DSH 목록, Codex 카탈로그, Claude Code 슬롯)
#      (캐시: ~/.config/vibe-proxy/models.json, 7일마다 또는 `vibe-proxy provider refresh`)
#    - 원래 provider 로 돌아가기: `vibe-proxy off` 는 서비스를 끄면서 vibe-proxy 가
#      설정한 에이전트를 원래대로 되돌리고, `vibe-proxy on` 이 다시 적용한다
#      (Claude Code 의 ANTHROPIC_BASE_URL 등 바꾸기 전 값을 기억해 뒀다가 복원)
```

`vibe-proxy on`·`off` 로 켜고 끄고, `state` 로 확인. 업데이트는 설치 스크립트 재실행 또는 `vibe-proxy update`. 로그: `journalctl --user -u vibe-proxy -f`

## License

[MIT](LICENSE)
