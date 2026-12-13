# Setting up your agents — `vibe-proxy provider`

```bash
vibe-proxy provider                            # menu (needs a terminal)
vibe-proxy provider list                       # what's installed, what's configured, the models
vibe-proxy provider pi mistral-medium-latest   # no menu, just set it
vibe-proxy provider refresh                    # re-probe which reasoning levels each model accepts
vibe-proxy provider effort mistral-large-4-0 high   # default level when a request has none
```

The menu lists the agents it found on the machine (directory **or** binary on `PATH`): **Claude Code, Codex CLI, OpenCode, pi, Goose, Hermes Agent, OpenClaw, DeepSeek Harness (DSH)**. ↑/↓ + Enter picks one, the next screen lists the chat models from Mistral (embeddings/audio filtered out, type to filter) next to the reasoning levels each one accepts, Enter writes the config and returns to the list showing `→ model`. Picking a model applies it right away — there is no separate level screen.

## What gets written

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

## Switching back

`vibe-proxy provider` remembers, per agent, what the selection keys pointed at *before* it touched them (`~/.config/vibe-proxy/agents.json`, mode 600): Claude Code's `model` + `env.ANTHROPIC_BASE_URL/API_KEY/AUTH_TOKEN/MODEL` + the `ANTHROPIC_DEFAULT_{OPUS,SONNET,HAIKU}_MODEL(_NAME)` picker slots, Codex `model`/`model_provider`/`model_reasoning_effort`/`model_catalog_json`, OpenCode's default `model`, pi's `defaultProvider`/`defaultModel`, Goose `GOOSE_PROVIDER`/`GOOSE_MODEL`, Hermes' `model.*`, OpenClaw's `agents.defaults.model.primary`, DSH's `agent-default-model`. Keys that didn't exist before are removed again; anything else you changed in the meantime is left alone (it's a key-level restore, not a file restore). The vibe-proxy provider entries — and the accumulated model lists they hold — stay in place so switching back is instant.

```
vibe-proxy off                        # stop the proxy AND restore the agents it configured
vibe-proxy on                         # start it and switch them back to vibe-proxy
vibe-proxy provider restore claude    # just one agent, service untouched
```

`provider list` and the menu show a restored agent as `paused — was → <model> (vibe-proxy on)`. Agents configured by an earlier version (before tracking) are picked up the next time you apply them: if the current selection already points at vibe-proxy, the previous values are recovered from the oldest `.bak-vibe-proxy-*` file.

## Reasoning levels, per model

Mistral doesn't publish which `reasoning_effort` values each model accepts, but it tells you when you send one it doesn't like: `reasoning_effort xhigh is not supported for this model, supported values: [high, low, …]`. That check happens before inference, so `vibe-proxy provider` **probes every model once** (8 in parallel, ~5 s for 35 models, no tokens billed) and caches the answer in `~/.config/vibe-proxy/models.json` together with the `/v1/models` metadata (context window, vision). The cache is refreshed after 7 days or on demand (`vibe-proxy provider refresh`).

Right now that gives: `mistral-large-4-0` → `low medium high`, `mistral-medium`/`small`/`magistral` and the `vibe-cli` models → `none high`, `zai-glm-5-3` → `low high max`, `glm-5-2`/`deepseek-v4-1` → the full `none … max`, `codestral`/`ministral` → none.

The model list shows these next to each model, and picking a model applies it right away — no separate level screen. Every level the model accepts is written where the agent can express it: OpenCode `variants` (one per level, pickable inside the agent as `provider/model#level`), pi `thinkingLevelMap`, DSH `reasoningEfforts`, Codex's catalog `supported_reasoning_levels`; Claude Code, which cannot send one, gets the level stored in the cache as the model's default and injected by the `/claude` route. Context window and vision from the same cache go into OpenCode's `limit`/`modalities`, pi's `contextWindow`/`input` and Codex's catalog `context_window`.

The proxy applies the same cache server-side for routers and clients that set effort themselves: on `/v1`, `/openai` and `/claude`, a request's `reasoning_effort` is clamped to the model's set, and `vibe-proxy provider effort <model> <level|off>` stores a per-model default that fills in when a request has none — 9router strips the field for models outside its own capability table, so the default is what restores it. See [routers.md](routers.md#effort-levels).

## Models accumulate per agent

`vibe-proxy provider <agent> <model>` **adds** the model to the agent instead of replacing the last one — pick several and the agent's own model picker lists them all:

- **OpenCode** — `provider.vibe-proxy.models` map grows (`provider/model#level` in the picker)
- **pi / OpenClaw** — the provider's `models` array grows
- **DSH** — the `vibe-proxy` block's `models` list grows (each entry keeps its `reasoningEfforts`)
- **Codex** — `~/.codex/vibe-proxy-models.json` grows and `model_catalog_json` points at it; the `/model` picker lists your models (with reasoning levels) above Codex's bundled ones. Regenerated from `codex debug models` on every apply, so it tracks Codex upgrades; without a `codex` binary the catalog key is skipped and models still work by name
- **Claude Code** — the `/model` picker's `opus` / `sonnet` / `haiku` rows are the slots: latest model → `opus`, the one before → `sonnet`, the one before that → `haiku` (shorter lists repeat the latest), each row labeled `… (vibe-proxy)`

Goose and Hermes have no model-list field in their configs; their `/model` commands fetch the list from the provider endpoint, which the proxy serves, so every model is pickable there too. The last model you apply is the agent's default in every case.
