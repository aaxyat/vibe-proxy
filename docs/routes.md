# Routes & request handling

vibe-proxy listens on `http://127.0.0.1:8788` (override with `install --host/--port`) and forwards everything to `api.mistral.ai`. Pick the base URL that matches your client's dialect:

| Base URL | For |
|---|---|
| `http://127.0.0.1:8788/v1` | OpenCode and anything else that accepts Mistral's native format |
| `http://127.0.0.1:8788/openai/v1` | strict OpenAI clients (Grok CLI, …) |
| `http://127.0.0.1:8788/claude` | Claude Code, the Anthropic SDK, OpenCode's `anthropic` provider |
| `http://127.0.0.1:8788/codex/v1` | Codex CLI |

## On every route

For every request that passes through:

- **`POST … /chat/completions` with a JSON-object body** — merges the Vibe CLI's `metadata` into the body (your own `metadata` fields are preserved), sets the CLI's `User-Agent`/`Accept`, then forwards it. See [Same shape as the official CLI](#same-shape-as-the-official-cli).
- **Everything else** — forwarded byte-for-byte (method, path, query, headers).
- **Responses** — streamed through unbuffered (chunked transfer), so SSE streaming works.
- **Your key** — never stored by the proxy unless you opt in via `login`; even then it is only attached when your request has no `Authorization` header, and it never leaves your machine except toward `api.mistral.ai`.
- **Malformed bodies** (broken JSON, non-standard constants such as `NaN`/`Infinity`, out-of-range integers) are passed through untouched rather than rewritten — the proxy never makes a request *more* broken than the client sent.
- **`reasoning_effort`** — clamped to the model's supported set when the model cache knows it (`xhigh`→`high`, `none`→lowest supported), and filled from the `vibe-proxy provider effort` default when the client sends none. See [routers.md](routers.md#effort-levels).
- **Prompt cache** — `prompt_cache_key` passes through unchanged, and `usage.prompt_tokens_details.cached_tokens` comes back untouched, including the final SSE usage chunk.

## Same shape as the official CLI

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

## `/openai` compat route

Mistral's API returns assistant `content` as an **array of parts** (`{"type":"thinking"…}`, `{"type":"text"…}`). OpenCode handles that fine; stricter OpenAI clients (e.g. **Grok CLI**) expect a plain string and crash with a serialization error.

Prefix the path with `/openai` and the proxy flattens responses back to the standard shape — `content: "…"` plus thinking text moved into `reasoning_content` — for both streaming and non-streaming:

```
base_url = "http://127.0.0.1:8788/openai/v1"   # instead of …/v1
```

It also strips fields Mistral forbids from echoing back (`model_id`, `reasoning_content`, `refusal`, `annotations`, `audio` in request `messages` — Mistral answers `422 extra_forbidden` to echoed fields, which is what verbatim clients send on turn 2+), rewrites `role: "developer"` to `"system"`, and strips OpenAI-only top-level fields strict clients send by default (`store`, `user`, `seed`, `web_search_options`, `safety_identifier`, `service_tier`, `verbosity`, `prediction`, `modalities`, `audio`; non-null `max_completion_tokens` is renamed to `max_tokens`).

Everything else is identical (key injection, `vibe_code` billing, byte-for-byte paths). The plain `/v1` route is untouched — clients that understand Mistral's native format keep getting it.

## `/claude` compat route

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
| `thinking: {"type":"enabled","budget_tokens":N}` / `output_config.effort` | `reasoning_effort` (`≤4096` low, `≤16384` medium, `≤32768` high, above max), then clamped per model |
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

## `/codex` compat route

Codex CLI only speaks the OpenAI **Responses API** (`wire_api = "responses"` since 0.17x), and Mistral serves one natively at `/v1/responses` — so the proxy mostly passes through. Prefix the path with `/codex` and it: merges `metadata.call_source = "vibe_code"` (Mistral accepts it on `/responses`), drops built-in tools Codex sends that Mistral rejects with `400 code 3051` (`web_search`, `namespace`, … — only client-executed `function` tools survive), and fits `reasoning.effort` to the model: Mistral refuses Codex's `xhigh`/`minimal` on most models, so the proxy looks the model up in the cache [`vibe-proxy provider`](providers.md) builds and sends the requested level if the model takes it, otherwise the nearest lower one (`xhigh` → `high`, `minimal` → `none`); if no effort was sent, it fills any `vibe-proxy provider effort` default (clamped to the model's set), while models with no reasoning or not in the cache get no effort at all. No `env_key` needed: without one Codex sends no Authorization header and the proxy attaches the stored key.
