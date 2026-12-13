#!/usr/bin/env bash
# vibe-proxy installer — downloads the latest release binary, and on Linux
# also installs the systemd service, then asks for your Mistral Vibe API key.
# One command:
#
#   curl -sSf https://raw.githubusercontent.com/aaxyat/vibe-proxy/main/install.sh | bash
#
# Extra args are passed to `vibe-proxy install` (Linux), e.g.:
#   curl -sSf …/install.sh | bash -s -- --host 0.0.0.0
set -euo pipefail

REPO="aaxyat/vibe-proxy"
BIN_DIR="${HOME}/.local/bin"
BIN="${BIN_DIR}/vibe-proxy"

info() { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31merror:\033[0m %s\n' "$*" >&2; exit 1; }

OS="$(uname -s)"
ARCH="$(uname -m)"    # Apple Silicon reports arm64, not aarch64
case "${OS}/${ARCH}" in
  Linux/x86_64)  ASSET="vibe-proxy-x86_64-linux.tar.gz" ;;
  Linux/aarch64) ASSET="vibe-proxy-aarch64-linux.tar.gz" ;;
  Darwin/x86_64) ASSET="vibe-proxy-x86_64-macos.tar.gz" ;;
  Darwin/arm64)  ASSET="vibe-proxy-aarch64-macos.tar.gz" ;;
  *) die "no prebuilt binary for ${OS}/${ARCH}.
Install from source:  cargo install --git https://github.com/${REPO}" ;;
esac

command -v curl >/dev/null 2>&1 || die "curl is required"

info "finding the latest release"
# NB: pipefail + grep -m1 조합은 curl 이 SIGPIPE 로 죽는 경쟁을 만든다 — sed 는 끝까지 읽는다
TAG="$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" \
  | sed -nE 's/.*"tag_name": *"([^"]+)".*/\1/p' || true)"
[ -n "${TAG}" ] || die "could not determine the latest release"

info "downloading vibe-proxy ${TAG} (${ASSET})"
mkdir -p "${BIN_DIR}"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT
curl -fsSL "https://github.com/${REPO}/releases/download/${TAG}/${ASSET}" -o "${TMP}/${ASSET}"
SUMS_CODE="$(curl -sSL -o "${TMP}/SHA256SUMS" -w '%{http_code}' "https://github.com/${REPO}/releases/download/${TAG}/SHA256SUMS" || true)"
case "${SUMS_CODE}" in
  200)
    EXPECTED_SHA="$(awk -v target="${ASSET}" '
      /^[[:space:]]*#/ || NF < 2 { next }
      {
        name = $2
        sub(/^\*/, "", name)
        sub(/^\.\//, "", name)
        n = split(name, parts, "/")
        if (name == target || parts[n] == target) { print tolower($1); exit }
      }' "${TMP}/SHA256SUMS")"
    [ -n "${EXPECTED_SHA}" ] || die "SHA256SUMS does not contain an entry for ${ASSET}"
    if command -v sha256sum >/dev/null 2>&1; then
      ACTUAL_SHA="$(sha256sum "${TMP}/${ASSET}" | awk '{print tolower($1)}')"
    elif command -v shasum >/dev/null 2>&1; then
      ACTUAL_SHA="$(shasum -a 256 "${TMP}/${ASSET}" | awk '{print tolower($1)}')"
    else
      die "sha256sum or shasum is required to verify ${ASSET}"
    fi
    [ "${EXPECTED_SHA}" = "${ACTUAL_SHA}" ] || die "checksum mismatch for ${ASSET} (expected ${EXPECTED_SHA}, got ${ACTUAL_SHA})"
    ;;
  404)
    printf '\033[1;33mnote:\033[0m release %s has no SHA256SUMS (legacy release) — skipping checksum verification\n' "${TAG}"
    ;;
  *)
    die "failed to download SHA256SUMS (HTTP ${SUMS_CODE})"
    ;;
esac
tar -xzf "${TMP}/${ASSET}" -C "${TMP}"
# v0.1.13 이하 tarball 은 멤버명이 vibe-proxy 가 아니라 에셋명과 같다 — 찾아서 맞춘다
if [ ! -f "${TMP}/vibe-proxy" ]; then
  mv "${TMP}/${ASSET%.tar.gz}" "${TMP}/vibe-proxy"
fi
[ -f "${TMP}/vibe-proxy" ] || die "unexpected tarball layout in ${ASSET}"
install -m 0755 "${TMP}/vibe-proxy" "${BIN}.tmp"
mv -f "${BIN}.tmp" "${BIN}"
printf '\033[1;32m==>\033[0m installed: %s\n' "${BIN}"

case ":${PATH}:" in
  *":${BIN_DIR}:"*) ;;
  *) printf '\033[1;33mnote:\033[0m %s is not on your PATH — add it:\n  export PATH="%s:$PATH"\n' "${BIN_DIR}" "${BIN_DIR}" ;;
esac

if [ ! -t 1 ]; then
  # no terminal on stdout (CI, piped further): leave the rest to the user
  printf '\nvibe-proxy downloaded. To finish:\n'
  if [ "${OS}" = "Darwin" ]; then
    printf '  %s login   # then start it:  %s run\n' "${BIN}" "${BIN}"
  else
    printf '  %s install\n  %s login\n' "${BIN}" "${BIN}"
  fi
  exit 0
fi

# macOS has no systemd — the proxy runs in the foreground there (vibe-proxy run).
if [ "${OS}" != "Darwin" ]; then
  info "installing the systemd service"
  "${BIN}" install "$@"
  printf '\n'
fi

# `curl | bash` reads the script from stdin (a pipe), so the key prompt must read the
# terminal directly — hence /dev/tty.
info "one more step — your Mistral Vibe API key"
printf '    get one at https://chat.mistral.ai/code/extensions  (Code → Vibe CLI → API 키 생성)\n'
if [ -r /dev/tty ] && [ -w /dev/tty ]; then
  "${BIN}" login < /dev/tty
else
  printf '\033[1;33mnote:\033[0m no terminal for input — run: vibe-proxy login\n'
fi

printf '\n'
"${BIN}" state
if [ "${OS}" = "Darwin" ]; then
  info "all set — start the proxy with:  vibe-proxy run"
  printf '    (it runs in the foreground of that terminal; Ctrl-C stops it)\n'
  printf '    then point your clients at http://127.0.0.1:8788/v1\n'
else
  info "done — point your clients at http://127.0.0.1:8788/v1"
  printf '\nlogs: journalctl --user -u vibe-proxy -f   |   stop: vibe-proxy off\n'
fi
printf 'update later:  re-run this install command, or just:  vibe-proxy update\n'
