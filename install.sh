#!/usr/bin/env bash
# vibe-proxy installer — downloads the latest release binary and installs the systemd service.
# Usage:  curl -sSf https://raw.githubusercontent.com/pinion05/vibe-proxy/main/install.sh | bash
#         (extra args are passed to `vibe-proxy install`, e.g. `bash -s -- --host 0.0.0.0`)
set -euo pipefail

REPO="pinion05/vibe-proxy"
BIN_DIR="${HOME}/.local/bin"
BIN="${BIN_DIR}/vibe-proxy"

info() { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31merror:\033[0m %s\n' "$*" >&2; exit 1; }

OS="$(uname -s)"
ARCH="$(uname -m)"
case "${OS}/${ARCH}" in
  Linux/x86_64) ASSET="vibe-proxy-x86_64-linux.tar.gz" ;;
  *) die "no prebuilt binary for ${OS}/${ARCH}.
Install from source:  cargo install --git https://github.com/${REPO}"
     ;;
esac

command -v curl >/dev/null 2>&1 || die "curl is required"

info "finding the latest release"
TAG="$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" \
  | grep -m1 '"tag_name"' | sed -E 's/.*"tag_name": *"([^"]+)".*/\1/')"
[ -n "${TAG}" ] || die "could not determine the latest release"

info "downloading vibe-proxy ${TAG} (${ASSET})"
mkdir -p "${BIN_DIR}"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT
curl -fsSL "https://github.com/${REPO}/releases/download/${TAG}/${ASSET}" -o "${TMP}/${ASSET}"
tar -xzf "${TMP}/${ASSET}" -C "${TMP}"
install -m 0755 "${TMP}/vibe-proxy" "${BIN}"
printf '\033[1;32m==>\033[0m installed: %s\n' "${BIN}"

case ":${PATH}:" in
  *":${BIN_DIR}:"*) ;;
  *) printf '\033[1;33mnote:\033[0m %s is not on your PATH — add it:\n  export PATH="%s:$PATH"\n' "${BIN_DIR}" "${BIN_DIR}" ;;
esac

# `curl | bash` 는 stdin 이 파이프라서 stdout TTY 여부로 판정한다
if [ -t 1 ]; then
  info "installing the systemd service"
  "${BIN}" install "$@"
  printf '\n'
  info "almost done — store your Mistral Vibe API key:"
  printf '  vibe-proxy login\n'
  printf '\n(Get a key: https://chat.mistral.ai/code/extensions → Vibe API 키 → API 키 생성)\n'
else
  printf '\nvibe-proxy downloaded. To finish:\n  %s install\n  vibe-proxy login\n' "${BIN}"
fi
