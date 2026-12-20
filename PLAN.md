# Multi-network downloads for Prism (fork)

Goal: one download manager instead of two. Prism keeps everything it does (browser capture,
32 connections, video, torrents) and gains what Plexo does: spreading one download's
connections over several networks at once (Ethernet + Wi-Fi + a tethered phone), so their
speeds add up.

Upstream declined the feature (issue #204, PR #243), so this lives in the fork
`H3lpix/prism-download-manager`, branch `feat/multi-network`. Base: PR #243 by
@InduwaraSMPN (MIT), rebased onto upstream `main`, then finished.

## Scope
- HTTP(S) downloads only. FTP, HLS/DASH, video (yt-dlp) and torrents stay on the default route.
- Off by default. Needs two or more chosen, connected networks; otherwise nothing changes.
- Not behind a proxy: a download through an HTTP/SOCKS proxy, or a configured system proxy,
  uses one network.

## Work split (agreed 2026-12-20)
| Part | Owner | Files |
|---|---|---|
| Rebase PR #243 onto main | Claude | `crates/prism-engine/src/http/download.rs` (conflict) |
| Engine: the 6 points of the maintainer's review on PR #243 | Codex (gpt-6.3-astra, high) | `crates/prism-engine/**` |
| Settings, request wiring, `list_networks` command, per-network progress | Claude | `crates/prism-core`, `app/src-tauri` |
| UI: Settings › Multiple networks, per-network speeds in the details window, translations | Claude | `app/src` |
| Verification (tests, clippy, build) and Codex adversarial review | Claude + Codex | — |
| Real test over Ethernet + Wi-Fi + mobile data, then publishing | user + Claude | — |

## Interfaces
- Engine: `DownloadRequest.networks: Vec<String>` (interface ids), `Engine::networks()`,
  `ProgressSnapshot.networks`.
- Core → UI (camelCase, decoupled from engine serde): `NetworkInfo {id, name, kind, addresses}`,
  `Progress.networks: NetworkUsage[] {id, name, kind, downloaded, speed}`.
- Settings: `networks: { enabled: bool, selected: string[] }`.

## Build notes (Windows)
The checkout path is long: set `CARGO_TARGET_DIR` to a short path or the MSVC linker fails
with LNK1104.
