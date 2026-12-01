# Release procedure

Tag it and push — CI (`.github/workflows/release.yml`) builds every platform and
publishes the release. Bump `version` in `Cargo.toml` first so the binary reports
the right one:

```bash
VERSION=0.1.x
# … bump Cargo.toml to ${VERSION}, commit …
git tag "v${VERSION}" && git push origin main "v${VERSION}"
```

Each release gets eight assets — a raw binary and a tarball per platform.
`vibe-proxy update` downloads the raw asset (its name must match `asset_name()`
in `src/main.rs`), the install script uses the tarball (the member inside must be
named `vibe-proxy`). The workflow's `package` step is the source of truth for
both rules.

| OS/arch | raw asset | tarball |
|---|---|---|
| linux/x86_64 | `vibe-proxy-x86_64-linux` | `vibe-proxy-x86_64-linux.tar.gz` |
| linux/aarch64 | `vibe-proxy-aarch64-linux` | `vibe-proxy-aarch64-linux.tar.gz` |
| macos/x86_64 | `vibe-proxy-x86_64-macos` | `vibe-proxy-x86_64-macos.tar.gz` |
| macos/aarch64 | `vibe-proxy-aarch64-macos` | `vibe-proxy-aarch64-macos.tar.gz` |

Runners: linux/x86_64 on `ubuntu-latest`, linux/aarch64 on `ubuntu-24.04-arm`
(native arm64), both macos targets on `macos-latest` (arm64 — x86_64
cross-compiles through the Xcode toolchain).

`vibe-proxy update` refuses anything that is not a recognized executable
(ELF/Mach-O magic check), so a broken asset cannot brick an install.

Until v0.1.13 releases were built by hand on a Linux box and shipped linux/x86_64
only.
