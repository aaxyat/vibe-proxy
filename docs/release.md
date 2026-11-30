# Release procedure

One binary, two assets per release — `vibe-proxy update` downloads the raw asset,
the install script uses the tarball:

```bash
VERSION=0.1.x
cargo build --release
cp target/release/vibe-proxy /tmp/vibe-proxy-x86_64-linux          # raw binary asset (update)
tar -czf /tmp/vibe-proxy-x86_64-linux.tar.gz -C /tmp vibe-proxy-x86_64-linux
gh release create "v${VERSION}" \
  /tmp/vibe-proxy-x86_64-linux \
  /tmp/vibe-proxy-x86_64-linux.tar.gz \
  --repo pinion05/vibe-proxy --title "vibe-proxy ${VERSION}" --notes "…"
```

Asset naming (`asset_name()` in `src/main.rs`):

| OS/arch | raw asset name |
|---|---|
| linux/x86_64 | `vibe-proxy-x86_64-linux` |
| linux/aarch64 | `vibe-proxy-aarch64-linux` |
| macos/x86_64 | `vibe-proxy-x86_64-macos` |
| macos/aarch64 | `vibe-proxy-aarch64-macos` |

Update `install.sh`'s `ASSET` when a new platform gets a prebuilt binary.
`vibe-proxy update` refuses anything that is not a recognized executable
(ELF/Mach-O magic check), so a broken asset cannot brick an install.
