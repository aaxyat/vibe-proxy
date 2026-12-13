# vibe-proxy — 한국어 빠른 시작

[← English](../README.md)

Mistral Vibe 요금제(Pro / Education / Team)에는 **월 $15 API 크레딧**과 **월 $150 Vibe & Studio 사용량**, 두 개의 한도가 따로 있다. 평범한 API 호출은 $15 쪽에서 나가지만, 공식 Vibe CLI 가 붙이는 `metadata.call_source = "vibe_code"` 가 있는 요청은 $150 쪽에서 나간다. vibe-proxy 는 이 필드를 통과하는 모든 요청에 투명하게 넣어 주는 0.4 MB 로컬 프록시다.

## 설치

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

## base URL

| base URL | 용도 |
|---|---|
| `http://127.0.0.1:8788/v1` | OpenCode 등 Mistral 네이티브 형식을 받아들이는 클라이언트 |
| `http://127.0.0.1:8788/openai/v1` | 엄격한 OpenAI 클라이언트(grok CLI 등) — 응답을 표준 문자열 형태로 재구성 |
| `http://127.0.0.1:8788/claude` | Claude Code — Anthropic Messages API 를 왕복 번역 |
| `http://127.0.0.1:8788/codex/v1` | Codex CLI — Responses API |

## 라우터 (OmniRoute · 9router)

OpenAI 호환 라우터에는 vibe-proxy 를 **커스텀 OpenAI 호환 provider** 로 등록한다 — prefix `vibe`, base URL `http://127.0.0.1:8788/openai/v1`. 모델은 `vibe/mistral-large-4-0` 처럼 부른다. `reasoning_effort` 는 모델이 실제로 받는 값으로 맞춰지고(`xhigh` → `high`), `prompt_cache_key` 와 `usage.prompt_tokens_details.cached_tokens`(프롬프트 캐시)는 그대로 지나간다. 9router 처럼 effort 를 떼는 라우터에는 `vibe-proxy provider effort mistral-large-4-0 high` 로 기본값을 넣어 둔다 → [routers.md](routers.md) (English)

## 주의

- **2026-11-30 실측 기준의 비공식 동작**이다. Mistral 이 언제든 바꾸거나 막을 수 있다 — 사용량이 엉뚱한 한도에서 나가면 [구독 페이지](https://admin.mistral.ai/subscription)를 확인하고 이슈를 열어 달라.
- Vibe 가 포함된 요금제가 필요하다. Free 요금제에는 돌릴 $150 한도 자체가 없다.
- Vibe & Studio 한도가 소진되면 **종량제가 꺼져 있는 경우** 다음 달까지 호출이 멈춘다 — 공식 Vibe CLI 와 같다.
- Mistral AI 와 무관한 프로젝트다.

## 더 보기

- [경로 상세](routes.md) — 공식 CLI 와 같은 요청 형태, `/openai`·`/claude`·`/codex` 변환 규칙 (English)
- [에이전트 설정](providers.md) — `vibe-proxy provider` 가 에이전트별로 어떤 파일에 무엇을 쓰는지, reasoning level, 되돌리기 (English)
