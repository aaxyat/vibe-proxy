# Routers — OmniRoute, 9router, and similar gateways

OmniRoute and 9router are OpenAI-compatible routers: they accept one `/v1` dialect, translate it per provider, and route by model prefix (`prefix/model`). vibe-proxy can sit on either side of one:

```
agents ──▶ router ──▶ vibe-proxy ──▶ api.mistral.ai      (recommended: the proxy is a provider node)
agents ──▶ vibe-proxy ──▶ router ──▶ providers           (VIBE_PROXY_UPSTREAM: the proxy is a client)
```

The first wiring keeps the billing trick intact — the proxy is the last hop before Mistral, so `metadata.call_source = "vibe_code"` always reaches the API. Use the second only when the router, not Mistral, is the destination you want.

Both wirings are covered by the same proxy-side wire contract (below): the proxy accepts the routers' OpenAI bodies when it is the upstream, clamps `reasoning_effort` to what the model really supports, and passes usage — including prompt-cache counts — through untouched.

## Router in front (recommended)

Point the router's custom OpenAI-compatible provider node at the proxy's `/openai` route. That route flattens Mistral's content-part arrays to the OpenAI string shape strict routers expect, and strips the fields Mistral rejects (`store`, `user`, `seed`, …).

### OmniRoute

1. **Providers → Add OpenAI Compatible**
   - **Name**: `vibe-proxy`
   - **Prefix**: `vibe` — must not be a built-in provider id/alias (`openai`, `cf`, …)
   - **API Type**: `Chat Completions`
   - **Base URL**: `http://127.0.0.1:8788/openai/v1` — up to `/v1`, not the full `/chat/completions` path
2. Create the node, then **Add Connection** with your Vibe API key. (The "API Key (for Check)" field only tests the connection; the connection key is what requests use. If you leave the connection key empty, the proxy attaches its own stored key — see `vibe-proxy login`.)
3. Pick models as `vibe/mistral-large-4-0`, `vibe/mistral-medium-latest`, `vibe/zai-glm-5-3`, … — the ids come from `GET /openai/v1/models`, which the proxy forwards to Mistral.
4. **Settings → AI → Thinking budget → `passthrough`**. OmniRoute otherwise strips or rewrites `reasoning_effort` before the request reaches the proxy.

OmniRoute resolves `vibe/<model>`, strips the `vibe/` prefix, translates to the node's OpenAI format, and posts to the base URL. The proxy sees a normal OpenAI chat request.

### 9router

1. Add an OpenAI-compatible provider (dashboard → Providers → add provider → OpenAI-compatible / "Add API Key").
   - **Base URL**: `http://127.0.0.1:8788/openai/v1`
   - **API Key**: your Vibe API key (or leave it empty and let the proxy use its stored key)
2. Use models as `<prefix>/mistral-large-4-0` — 9router strips its routing prefix before calling the node.

9router decides thinking per model from its own capability table. For a model it has no entry for, it **strips `reasoning_effort`** before the request leaves 9router. The proxy puts the level back when you set a per-model default:

```bash
vibe-proxy provider refresh                       # probe each model's supported levels (no tokens)
vibe-proxy provider effort mistral-large-4-0 high
```

`provider refresh` writes `~/.config/vibe-proxy/models.json`; the proxy uses it to clamp values and to fill a default. With OmniRoute's passthrough mode the default is only a fallback — a level the router sends always wins.

### Verify the hop

```bash
# what the proxy exposes to the router
curl -s http://127.0.0.1:8788/openai/v1/models | head -c 200

# one request as the router sends it (prefix + effort + cache key)
curl http://127.0.0.1:8788/openai/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"vibe/mistral-large-4-0","reasoning_effort":"xhigh",
       "prompt_cache_key":"conv-42","stream":true,"stream_options":{"include_usage":true},
       "messages":[{"role":"user","content":"hi"}]}'
```

`xhigh` is not in `mistral-large-4-0`'s set (`low`, `medium`, `high`); the proxy sends `high` instead of letting Mistral answer `400`. The prefix is removed only when the rest of the id is a model the cache knows — Mistral ids contain no `/`, so `vibe/unknown` is left alone rather than silently renamed.

## Proxy in front (`VIBE_PROXY_UPSTREAM`)

Put the router's OpenAI base URL in the proxy's upstream and store the router's key:

```bash
VIBE_PROXY_UPSTREAM=http://127.0.0.1:20128  vibe-proxy run
vibe-proxy login                            # store the router's API key, not Mistral's
```

The proxy forwards `/v1/chat/completions` to `<upstream>/v1/chat/completions`, keeps the client's `reasoning_effort`, and returns the router's response as-is on `/v1`. Two caveats:

- The proxy injects the Vibe CLI's `metadata` on chat requests. Whether it survives to Mistral depends on the router's translation — OmniRoute and 9router both carry unknown OpenAI-style fields, but do not rely on it. For quota routing, prefer the router-in-front wiring.
- `/claude` and `/codex` translations happen in the proxy before the router sees them; the router must accept the resulting OpenAI/Responses bodies.

## Wire contract

### Requests

| Field | What happens |
|---|---|
| `model` | `prefix/model` is stripped when `model` is in the model cache; the cache is also used for effort clamping |
| `reasoning_effort` | Clamped to the model's supported set (`xhigh`→`high`, `minimal`→`none`/lowest, `none`→lowest when unsupported). A model probed as non-reasoning gets the field removed. If the client sends none, the model default from `vibe-proxy provider effort` is added |
| `prompt_cache_key` | Forwarded unchanged — Mistral uses it to pin the prompt-cache prefix |
| `stream`, `stream_options` | Forwarded unchanged (`include_usage` is what makes Mistral emit the final usage chunk) |
| `metadata` | Merged, not replaced: the router's fields stay, Vibe's `call_source`/`call_type`/ids are added |
| `store`, `user`, `seed`, `web_search_options`, `safety_identifier`, `service_tier`, `verbosity`, `prediction`, `modalities`, `audio` | Removed on `/openai` (Mistral `422 extra_forbidden`); non-null `max_completion_tokens` is renamed to `max_tokens` |
| `messages[].model_id`, `messages[].reasoning_content`, `refusal`, `annotations`, `audio` | Removed on `/openai` (Mistral rejects echoed fields); `messages[].role == "developer"` is mapped to `"system"` |
| Anthropic `thinking` / `output_config.effort` | On `/claude`, `{"type":"enabled","budget_tokens":N}` becomes `reasoning_effort` (`≤4096`→`low`, `≤16384`→`medium`, `≤32768`→`high`, above→`max`), or `output_config.effort` when set; then clamped per model (`thinking.type="disabled"` leaves effort unset) |
| Anthropic `cache_control` | Dropped — Mistral has no cache markers |

### Responses

| Field | What happens |
|---|---|
| `usage.prompt_tokens` | Untouched; Mistral counts cached tokens inside it, same as OpenAI |
| `usage.prompt_tokens_details.cached_tokens` | Untouched on `/v1` and `/openai`, including the final SSE usage chunk (`choices: []`) — this is what routers record as a cache hit |
| `/claude` usage | `input_tokens` = `prompt_tokens − cached_tokens`; `cache_read_input_tokens` = `cached_tokens` (Anthropic semantics) |
| content parts | `/openai` flattens `[{type:"text"}]` → `content: "…"` and moves thinking to `reasoning_content`; `/v1` leaves Mistral's native shape |
| headers | Everything except hop-by-hop headers passes both ways (`x-request-id`, rate-limit headers, router cache headers) |
| errors | Passed through with the upstream status; `/claude` rewraps them as `{"type":"error", …}` |

## Effort levels

Mistral's `reasoning_effort` set is per model (examples from the API: `mistral-large-4-0` → `low`/`medium`/`high`; `zai-glm-5-3` → `low`/`high`/`max`, no `none`). The proxy learns each model's set from the `400` validation message during `vibe-proxy provider refresh` — no inference tokens are spent — and stores it in `models.json`.

| Requested | Model supports | Sent upstream |
|---|---|---|
| `high` | `low,medium,high` | `high` |
| `xhigh` | `low,medium,high` | `high` |
| `minimal` | `low,medium,high` | `low` |
| `none` | `low,high,max` | `low` |
| `max` | `low,high,max` | `max` |
| `max` | `low,medium,high` | `high` |
| `xhigh` | `low,high,xhigh` | `xhigh` |
| any | unknown (not probed) | unchanged — the API decides |
| `reasoning_effort` absent | any | the `provider effort` default, clamped by the same rule |

`max` is the top of Mistral's ladder (`none < minimal < low < medium < high < xhigh < max`). It is sent as-is only to a model that lists it — `zai-glm-5-3` does (`low`, `high`, `max`), `mistral-large-4-0` does not (`low`, `medium`, `high`), so `max` there becomes `high`. A per-model default of `max` follows the same rule: clamped at request time, so it survives a later `provider refresh` that changes the set.

Without a model cache the proxy passes the client's value through untouched (today's behavior). Run `vibe-proxy provider refresh` once after install; the cache is valid for 7 days and refreshed by `provider` applies too.
