//! vibe-proxy — api.mistral.ai 로컬 리버스 프록시
//!
//! chat/completions POST 본문에 공식 Vibe CLI 와 같은 metadata(call_source = "vibe_code" 등)
//! 와 User-Agent 를 넣어
//! Mistral 플랜 사용량이 월 $15 API 크레딧 대신 월 $150 Vibe & Studio 할당량에서
//! 차감되게 한다(2026-11-30 실측 기준, 비공식 동작 — README 참고).
//!
//! /openai 접두 경로(예: base_url …/openai/v1)는 업스트림에 /v1 로 보내고
//! 응답의 content 파트 배열을 표준 문자열로 재구성한다(content 문자열 +
//! reasoning_content). grok CLI 처럼 Mistral 원형을 못 받아들이는 클라이언트용.
//! 요청 쪽에서는 Mistral 이 금지하는 역주행 필드(model_id·reasoning_content)를
//! messages 에서 제거해 다턴 왕복 422 를 막는다.
//! 기존 /v1 경로는 바이트 단위 통과 그대로.
//!
//! /claude 접두 경로(예: ANTHROPIC_BASE_URL …/claude)는 Anthropic Messages API 를
//! Mistral chat/completions 로 왕복 번역한다 — Claude Code 나 anthropic 프로바이더용.
//! 요청은 화이트리스트 방식으로 옮기고(tool_use/tool_result/image/text), 응답은
//! SSE 이든 아니든 Anthropic 형식(message_start → content_block_* → message_delta →
//! message_stop)으로 되돌린다. Mistral 의 thinking 파트는 thinking 블록으로,
//! 오류는 {"type":"error",…} 로. count_tokens 는 로컬 추정으로 응답한다.
//!
//! /codex 접두 경로는 Codex CLI 의 Responses API 요청을 Mistral 의 /v1/responses 로
//! 넘긴다(Mistral 이 Responses 를 자체 지원하므로 번역 없음) — Mistral 이 거부하는
//! 내장 툴(web_search·namespace)과 reasoning.effort 만 빼고 metadata 는 주입한다.
//!
//! vibe-proxy provider: 설치된 에이전트(Claude Code·Codex·OpenCode·pi·Goose·Hermes·
//! OpenClaw·DSH)를 감지하고 화살표 메뉴로 모델을 골라 각 에이전트 설정에 적용한다.
//! 모델별 reasoning_effort 집합은 지원하지 않는 값을 보내면 400 메시지에 알려 주는 것을
//! 이용해 한 번씩 프로브해 ~/.config/vibe-proxy/models.json 에 캐시하고, /codex·/claude
//! 라우트가 그 캐시로 effort 를 맞춘다(추론 전 검증이라 토큰이 들지 않는다).
//! 적용할 때 에이전트별 "바꾸기 전 선택 값"을 agents.json 에 기록해 뒀다가 `vibe-proxy off`
//! (또는 `provider restore`) 는 그 키들만 원래대로 되돌리고 `on` 은 다시 적용한다.
//!
//! 설계(메모리 최적화): std 동기 소켓 + rustls + serde_json. 비동기 런타임 없음.
//! 스레드-per-접속(스택 256KB), 업스트림은 요청마다 새 연결, 응답은 청크 스트리밍.
//! idle systemd 메모리 ≈ 0.4MB.
//!
//! 명령:
//!   vibe-proxy run [--host H] [--port P]   프록시 실행(기본 동작)
//!   vibe-proxy install [--host H] [--port P]
//!                                          systemd user 서비스로 설치+시작
//!   vibe-proxy update                       GitHub latest 릴리스로 자기 자신 교체
//! //!   vibe-proxy on / off / state            서비스 켜기·끄기·종합 상태(off 는 에이전트 설정도 원래대로)
//!   vibe-proxy login [--key KEY]           Vibe API 키 저장(클라이언트가 키를
//!                                          안 보낼 때 프록시가 대신 넣음)
//!   vibe-proxy provider [list|<agent> <model>]
//!                                          설치된 에이전트 감지 + 화살표 메뉴로
//!                                          모델을 골라 에이전트 설정에 적용.
//!                                          지원 reasoning level 은 전부 variants 로
//!                                          기록해 에이전트 안에서 고르게 한다.
//!                                          모델은 누적된다 — 여러 모델을 등록해 두고
//!                                          에이전트 내부 피커에서 고른다(OpenCode models,
//!                                          pi·OpenClaw 배열, DSH 목록, Codex 카탈로그,
//!                                          Claude Code opus/sonnet/haiku 슬롯)
//!   vibe-proxy uninstall / purge           uninstall=서비스만, purge=전부(키·설정·바이너리)
//!   vibe-proxy help / version

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const REPO: &str = "pinion05/vibe-proxy";
const HEAD_CAP: usize = 64 * 1024;
const BODY_CAP: u64 = 64 * 1024 * 1024;
const STACK_SIZE: usize = 256 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(300);
const SERVICE_NAME: &str = "vibe-proxy.service";

const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "accept-encoding",
    "proxy-connection",
];

const RESP_DROP: &[&str] = &[
    "transfer-encoding",
    "content-length",
    "connection",
    "content-encoding",
    "keep-alive",
];

// ---------------------------------------------------------------------------
// 공용 설정
// ---------------------------------------------------------------------------

fn config_dir() -> PathBuf {
    if let Ok(x) = std::env::var("XDG_CONFIG_HOME") {
        if !x.is_empty() {
            return PathBuf::from(x).join("vibe-proxy");
        }
    }
    home_dir().join(".config").join("vibe-proxy")
}

fn home_dir() -> PathBuf {
    std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/"))
}

fn key_file_path() -> PathBuf {
    std::env::var("VIBE_PROXY_KEY_FILE")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| config_dir().join("key"))
}

/// 보조 키: 클라이언트가 Authorization 을 안 보냈을 때만 사용.
fn load_key() -> Option<String> {
    std::fs::read_to_string(key_file_path())
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

// ---------------------------------------------------------------------------
// 메인 / 명령 분기
// ---------------------------------------------------------------------------

fn main() {
    // SIGPIPE 를 기본 동작으로 되돌린다 — `vibe-proxy state | head` 처럼 출력 파이프가
    // 닫히는 경우 println! 이 panic(Broken pipe)으로 죽는 대신 조용히 끝나게.
    #[cfg(unix)]
    unsafe {
        extern "C" {
            fn signal(signum: i32, handler: usize) -> usize;
        }
        signal(13 /* SIGPIPE */, 0 /* SIG_DFL */);
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("run") => run_proxy(if args.is_empty() { &[] } else { &args[1..] }),
        Some("install") => cmd_install(&args[1..]),
        Some("uninstall") => cmd_uninstall(),
        Some("purge") => cmd_purge(),
        Some("update") => cmd_update(&args[1..]),
        Some("on") => cmd_on(),
        Some("off") => cmd_off(),
        Some("state") | Some("status") => cmd_state(),
        Some("health") => cmd_health(),
        Some("login") => cmd_login(&args[1..]),
        Some("provider") => cmd_provider(&args[1..]),
        Some("help") | Some("-h") | Some("--help") => {
            print_usage();
        }
        Some("version") | Some("-V") | Some("--version") => {
            println!("vibe-proxy {}", VERSION);
        }
        Some(other) => {
            eprintln!("unknown command: {}", other);
            print_usage();
            std::process::exit(2);
        }
    }
}

fn print_usage() {
    println!(
        "vibe-proxy {} — route Mistral API usage to your Vibe & Studio quota

  vibe-proxy            run the proxy in the foreground
  vibe-proxy install    install and start the systemd service (Linux only; safe to re-run)
  vibe-proxy update     update to the latest release and restart the service
  vibe-proxy state      show version, service, memory, listener, key
  vibe-proxy on         start the service and switch paused agents back to vibe-proxy
  vibe-proxy off        stop the service and restore the agents it configured (on undoes it)
  vibe-proxy login      store your Mistral Vibe API key
  vibe-proxy provider   pick an installed agent (Claude Code, Codex, OpenCode, pi, …)
                        and a Mistral model; writes the agent's config for you
                        provider restore [agent]  put it back on its old provider
                        provider effort <model> <level|off>
                                                  default reasoning_effort for the model
                                                  (clamping for routers: /v1, /openai)
  vibe-proxy health     exit 0 if the proxy accepts connections (container healthcheck)
  vibe-proxy uninstall  remove the service (keeps your key)
  vibe-proxy purge      remove everything: service, key, config, binary

options  --host / --port   install and run only (default 127.0.0.1:8788)
         --key             login only (omit to type it, hidden)
routes   /v1      Mistral native, byte-for-byte
         /openai  …/openai/v1  responses flattened to OpenAI shape (grok CLI 등)
         /claude  …/claude     Anthropic Messages API translated (Claude Code 등)
         /codex   …/codex/v1   Responses API passthrough for Codex CLI (tools filtered)
env      PORT · VIBE_PROXY_HOST · VIBE_PROXY_UPSTREAM · VIBE_PROXY_KEY_FILE
         VIBE_PROXY_CLAUDE_MODEL · VIBE_PROXY_CLAUDE_FAST_MODEL",
        VERSION
    );
}

/// --key value / --host value / --port value 플래그 파싱(나머지는 무시).
fn flag_value(args: &[String], name: &str) -> Option<String> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == name {
            return args.get(i + 1).cloned();
        }
        i += 1;
    }
    None
}

// ---------------------------------------------------------------------------
// install / uninstall / on / off / status
// ---------------------------------------------------------------------------

fn unit_path() -> PathBuf {
    home_dir()
        .join(".config")
        .join("systemd")
        .join("user")
        .join(SERVICE_NAME)
}

/// systemctl 실행. 바이너리가 없거나 실행 불가면 None.
fn systemctl(args: &[&str]) -> Option<std::process::Output> {
    let mut cmd = std::process::Command::new("systemctl");
    cmd.args(args);
    // headless 세션(SSH 등)에서 user bus 를 못 찾는 경우 표준 경로로 잡아준다
    if std::env::var("DBUS_SESSION_BUS_ADDRESS").is_err() {
        let uid = libc_uid();
        cmd.env(
            "DBUS_SESSION_BUS_ADDRESS",
            format!("unix:path=/run/user/{}/bus", uid),
        );
    }
    cmd.output().ok()
}

fn libc_uid() -> u32 {
    // 외부 크레이트 없이 uid 얻기: /proc/self/status 의 Uid: 줄
    if let Ok(s) = std::fs::read_to_string("/proc/self/status") {
        for line in s.lines() {
            if let Some(rest) = line.strip_prefix("Uid:") {
                if let Some(first) = rest.split_whitespace().next() {
                    if let Ok(v) = first.parse::<u32>() {
                        return v;
                    }
                }
            }
        }
    }
    1000
}

fn binary_path() -> PathBuf {
    std::env::current_exe()
        .and_then(|p| p.canonicalize().or(Ok(p)))
        .unwrap_or_else(|_| PathBuf::from("vibe-proxy"))
}

/// 유닛 파일에서 Environment=KEY=VALUE 값을 꺼낸다(재설치 시 기존 설정 승계용).
fn unit_env(text: &str, key: &str) -> Option<String> {
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("Environment=") {
            if let Some((k, v)) = rest.split_once('=') {
                if k == key {
                    return Some(v.to_string());
                }
            }
        }
    }
    None
}

fn service_active() -> bool {
    matches!(
        systemctl(&["--user", "is-active", SERVICE_NAME]),
        Some(o) if o.status.success()
    )
}

// macOS 에는 systemd 가 없다 — 유닛 파일을 만들지 않고 실행법만 안내한다.
#[cfg(target_os = "macos")]
fn cmd_install(_args: &[String]) {
    eprintln!("systemd services are Linux-only — on macOS, run the proxy in the foreground instead:");
    eprintln!("    vibe-proxy run");
    std::process::exit(1);
}

#[cfg(not(target_os = "macos"))]
fn cmd_install(args: &[String]) {
    // 재실행 시 기존 host/port 를 물려받는다(명시적 플래그가 우선) — 반복 설치가 안전한 갱신
    let existing_unit = std::fs::read_to_string(unit_path()).ok();
    let host = flag_value(args, "--host")
        .or_else(|| existing_unit.as_deref().and_then(|t| unit_env(t, "VIBE_PROXY_HOST")))
        .unwrap_or_else(|| "127.0.0.1".into());
    let port = flag_value(args, "--port")
        .or_else(|| existing_unit.as_deref().and_then(|t| unit_env(t, "PORT")))
        .unwrap_or_else(|| "8788".into());

    let exe = binary_path();
    let unit = format!(
        "[Unit]\nDescription=vibe-proxy — route Mistral API usage to your Vibe & Studio quota\nAfter=network-online.target\n\n[Service]\nExecStart={} run\nEnvironment=VIBE_PROXY_HOST={}\nEnvironment=PORT={}\nRestart=always\nRestartSec=3\n\n[Install]\nWantedBy=default.target\n",
        exe.display(),
        host,
        port
    );
    let unchanged = existing_unit.as_deref() == Some(unit.as_str());
    if !unchanged {
        let dir = unit_path().parent().unwrap().to_path_buf();
        if let Err(e) = std::fs::create_dir_all(&dir) {
            eprintln!("failed to create {}: {}", dir.display(), e);
            std::process::exit(1);
        }
        if let Err(e) = std::fs::write(unit_path(), unit) {
            eprintln!("failed to write {}: {}", unit_path().display(), e);
            std::process::exit(1);
        }
    }
    let _ = std::fs::create_dir_all(config_dir());
    println!(
        "✓ unit {} ({}:{})",
        if unchanged { "unchanged" } else { "written" },
        host,
        port
    );

    if systemctl(&["--user", "daemon-reload"]).is_none() {
        eprintln!("systemctl not available — start manually: vibe-proxy run");
        std::process::exit(1);
    }
    let _ = systemctl(&["--user", "enable", SERVICE_NAME]);
    match systemctl(&["--user", "restart", SERVICE_NAME]) {
        Some(o) if o.status.success() => println!("✓ service installed and started"),
        Some(o) => {
            eprintln!("⚠ service start failed: {}", String::from_utf8_lossy(&o.stderr).trim());
            eprintln!("  hint: headless/SSH 세션이면 user bus 경로를 확인할 것:");
            eprintln!("        export DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/{}/bus", libc_uid());
        }
        None => {}
    }
    println!();
    if load_key().is_some() {
        println!("✓ key: configured");
    } else {
        println!("next: vibe-proxy login   # store your Vibe API key");
    }
    println!(
        "tip: to keep it running across reboots without being logged in,\n     run: loginctl enable-linger $USER"
    );
}

/// 서비스만 제거(키·바이너리 유지).
/// 되돌린/다시 적용한 에이전트 결과를 한 줄씩 찍는다.
fn print_agent_changes(results: &[(String, String, std::io::Result<usize>)], verb: &str) {
    for (id, model, res) in results {
        match res {
            Ok(_) => println!("  {} {} ({})", verb, agent_name(id), model),
            Err(e) => eprintln!("  ✗ {}: {}", agent_name(id), e),
        }
    }
}

fn cmd_uninstall() {
    // 서비스가 사라지면 에이전트들이 프록시를 못 찾으니 vibe-proxy 가 바꿔 둔 것부터 되돌린다
    print_agent_changes(&restore_agents(&home_dir(), None), "restored");
    let _ = systemctl(&["--user", "disable", "--now", SERVICE_NAME]);
    let _ = systemctl(&["--user", "daemon-reload"]);
    let _ = std::fs::remove_file(unit_path());
    println!("✓ service removed (key kept — vibe-proxy purge removes everything)");
}

/// 전부 제거: 서비스·키·설정·바이너리.
fn cmd_purge() {
    print_agent_changes(&restore_agents(&home_dir(), None), "restored");
    let _ = systemctl(&["--user", "disable", "--now", SERVICE_NAME]);
    let _ = systemctl(&["--user", "daemon-reload"]);
    let _ = std::fs::remove_file(unit_path());
    println!("✓ service removed");
    let _ = std::fs::remove_dir_all(config_dir());
    println!("✓ key and config removed");
    if let Ok(exe) = std::env::current_exe() {
        if std::fs::remove_file(&exe).is_ok() {
            println!("✓ binary removed ({})", exe.display());
        }
    }
}

/// 켜기: 서비스 시작 + 꺼 둔(off·restore) 에이전트를 다시 vibe-proxy 로.
fn cmd_on() {
    #[cfg(target_os = "macos")]
    println!("note: systemd services are Linux-only — run `vibe-proxy run` in a terminal to start the proxy");
    #[cfg(not(target_os = "macos"))]
    match systemctl(&["--user", "start", SERVICE_NAME]) {
        Some(o) if o.status.success() => println!("✓ vibe-proxy on"),
        Some(o) => eprintln!("failed: {}", String::from_utf8_lossy(&o.stderr).trim()),
        None => eprintln!("systemctl not available — is vibe-proxy installed? (vibe-proxy install)"),
    }
    let base = provider_base_url(&[]);
    let results = reapply_paused(&home_dir(), &base, load_key().as_deref());
    if !results.is_empty() {
        println!("agents switched back to vibe-proxy:");
        print_agent_changes(&results, "→");
    }
}

/// 끄기: 서비스 정지 + vibe-proxy 가 설정한 에이전트를 원래 provider 로 되돌린다.
/// (`vibe-proxy on` 이 다시 적용한다)
fn cmd_off() {
    #[cfg(target_os = "macos")]
    println!("note: systemd services are Linux-only — stop `vibe-proxy run` if running in a terminal");
    #[cfg(not(target_os = "macos"))]
    match systemctl(&["--user", "stop", SERVICE_NAME]) {
        Some(o) if o.status.success() => println!("✓ vibe-proxy off"),
        Some(o) => eprintln!("failed: {}", String::from_utf8_lossy(&o.stderr).trim()),
        None => eprintln!("systemctl not available — is vibe-proxy installed? (vibe-proxy install)"),
    }
    let results = restore_agents(&home_dir(), None);
    if !results.is_empty() {
        println!("agents back on their own providers:");
        print_agent_changes(&results, "restored");
        println!("  (`vibe-proxy on` switches them back)");
    }
}

/// 종합 상태: 버전·서비스·메모리·리슨·키·경로·최근 로그.
fn cmd_state() {
    println!("vibe-proxy {}", VERSION);

    let mut active_state = String::new();
    let mut sub_state = String::new();
    let mut memory: Option<u64> = None;
    let mut since = String::new();
    if let Some(o) = systemctl(&[
        "--user",
        "show",
        SERVICE_NAME,
        "-p",
        "ActiveState",
        "-p",
        "SubState",
        "-p",
        "MemoryCurrent",
        "-p",
        "ActiveEnterTimestamp",
    ]) {
        for line in String::from_utf8_lossy(&o.stdout).lines() {
            if let Some((k, v)) = line.split_once('=') {
                match k {
                    "ActiveState" => active_state = v.to_string(),
                    "SubState" => sub_state = v.to_string(),
                    "MemoryCurrent" => memory = v.parse().ok(),
                    "ActiveEnterTimestamp" => since = v.to_string(),
                    _ => {}
                }
            }
        }
    }
    let active = active_state == "active";
    let mem = match memory {
        Some(b) => format!("{:.1} MB", b as f64 / 1_048_576.0),
        None => "—".to_string(),
    };
    println!(
        "service  : {}{}{}",
        if active { "active" } else { "inactive" },
        if !sub_state.is_empty() && sub_state != "dead" { format!(" ({})", sub_state) } else { String::new() },
        if active { format!("   since {}   memory {}", since, mem) } else { String::new() }
    );

    let unit = std::fs::read_to_string(unit_path()).ok();
    let host = unit
        .as_deref()
        .and_then(|t| unit_env(t, "VIBE_PROXY_HOST"))
        .unwrap_or_else(|| "127.0.0.1".into());
    let port = unit
        .as_deref()
        .and_then(|t| unit_env(t, "PORT"))
        .unwrap_or_else(|| "8788".into());
    let port_num = port.parse::<u16>().unwrap_or(8788);
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port_num));
    let listening = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
        .map(|_| true)
        .unwrap_or(false);
    println!(
        "listen   : {}:{}{}",
        host,
        port,
        if listening { "   (reachable)" } else { "" }
    );
    match load_key() {
        Some(k) => {
            let tail: String = k.chars().skip(k.len().saturating_sub(4)).collect();
            println!("key      : configured (…{})", tail);
        }
        None => println!("key      : not set (vibe-proxy login)"),
    }
    println!(
        "upstream : {}",
        std::env::var("VIBE_PROXY_UPSTREAM").unwrap_or_else(|_| "https://api.mistral.ai".into())
    );
    if let Some(a) = agents_summary(&home_dir()) {
        println!("agents   : {}", a);
    }
    println!("binary   : {}", binary_path().display());
    println!("unit     : {}", unit_path().display());
    println!("key file : {}", key_file_path().display());
    if let Some(o) = std::process::Command::new("journalctl")
        .args(["--user", "-u", "vibe-proxy", "-n", "3", "--no-pager", "-o", "cat"])
        .output()
        .ok()
    {
        let stdout_str = String::from_utf8_lossy(&o.stdout);
        let logs: Vec<&str> = stdout_str
            .lines()
            .filter(|l| !l.is_empty())
            .collect();
        if !logs.is_empty() {
            println!("last log :");
            for l in logs {
                println!("  {}", l);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// update (자기 자신을 GitHub latest 로 교체 — 의존성 0: 프록시의 TLS 스택 재사용)
// ---------------------------------------------------------------------------

fn asset_name() -> Option<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Some("vibe-proxy-x86_64-linux"),
        ("linux", "aarch64") => Some("vibe-proxy-aarch64-linux"),
        ("macos", "x86_64") => Some("vibe-proxy-x86_64-macos"),
        ("macos", "aarch64") => Some("vibe-proxy-aarch64-macos"),
        _ => None,
    }
}

fn split_url(url: &str) -> std::io::Result<(String, String, String)> {
    // (origin, host:port, path)
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "bad url"))?;
    let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
    let origin = format!("{}://{}", scheme, host);
    let path = if path.is_empty() { "/".to_string() } else { format!("/{}", path) };
    Ok((origin, host.to_string(), path))
}

fn resolve_location(base: &str, loc: &str) -> String {
    if loc.contains("://") {
        return loc.to_string();
    }
    match base.split_once("://") {
        Some((scheme, rest)) => {
            let host = rest.split('/').next().unwrap_or("");
            format!("{}://{}{}", scheme, host, if loc.starts_with('/') { loc.to_string() } else { format!("/{}", loc) })
        }
        None => loc.to_string(),
    }
}

/// 최소한의 HTTPS GET(리다이렉트 추적). 프로세스 외부 프로그램 없이 코어의 rustls 스택 재사용.
fn http_get(url: &str) -> std::io::Result<(u16, Vec<u8>)> {
    http_get_auth(url, None)
}

/// bearer 가 있으면 Authorization 헤더를 붙인다(모델 목록을 업스트림에서 직접 받을 때).
fn http_get_auth(url: &str, bearer: Option<&str>) -> std::io::Result<(u16, Vec<u8>)> {
    http_request("GET", url, None, bearer)
}

/// 최소한의 HTTP 요청(GET·POST 등, 리다이렉트 추적). body 가 있으면 본문 전송.
fn http_request(method: &str, url: &str, body: Option<&[u8]>, bearer: Option<&str>) -> std::io::Result<(u16, Vec<u8>)> {
    http_request_headers(method, url, body, bearer, &[])
}

fn http_request_headers(
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    bearer: Option<&str>,
    extra_headers: &[(&str, &str)],
) -> std::io::Result<(u16, Vec<u8>)> {
    let mut current = url.to_string();
    let mut cur_method = method.to_string();
    let mut cur_body = body;
    let mut cur_bearer = bearer;
    for _ in 0..6 {
        let (origin, host, path) = split_url(&current)?;
        let mut stream: Box<dyn ReadWrite> = connect_upstream(&origin)?;
        let auth = match cur_bearer {
            Some(k) => format!("Authorization: Bearer {}\r\n", k),
            None => String::new(),
        };
        let extra = match cur_body {
            Some(b) => format!("Content-Type: application/json\r\nContent-Length: {}\r\n", b.len()),
            None => String::new(),
        };
        let mut custom = String::new();
        for (k, v) in extra_headers {
            custom.push_str(&format!("{}: {}\r\n", k, v));
        }
        let req = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nUser-Agent: vibe-proxy/{}\r\nAccept: application/octet-stream, application/vnd.github+json, application/json\r\n{}{}{}Connection: close\r\n\r\n",
            cur_method, path, host, VERSION, auth, extra, custom
        );
        stream.write_all(req.as_bytes())?;
        if let Some(b) = cur_body {
            stream.write_all(b)?;
        }
        stream.flush()?;
        let mut ureader = BufReader::with_capacity(16384, stream);
        let status_line = read_line_capped(&mut ureader, HEAD_CAP)?;
        if status_line.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "empty response",
            ));
        }
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "malformed status line"))?;
        let mut uheaders: Vec<(String, String)> = Vec::new();
        loop {
            let hl = read_line_capped(&mut ureader, HEAD_CAP)?;
            if hl.is_empty() {
                break;
            }
            let hl = hl.trim_end_matches(['\r', '\n']);
            if hl.is_empty() {
                break;
            }
            if let Some((k, v)) = hl.split_once(':') {
                uheaders.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
            }
        }
        let ucl = header_get(&uheaders, "content-length").and_then(|v| v.parse::<u64>().ok());
        let uchunked = header_get(&uheaders, "transfer-encoding")
            .map(|v| v.to_ascii_lowercase().contains("chunked"))
            .unwrap_or(false);
        let resp_body = read_body_full(&mut ureader, ucl, uchunked)?;
        if (300..400).contains(&status) {
            if let Some((_, loc)) = uheaders.iter().find(|(k, _)| k == "location") {
                let next = resolve_location(&current, loc);
                if let Ok((next_origin, _, _)) = split_url(&next) {
                    if next_origin != origin {
                        cur_bearer = None;
                    }
                }
                if matches!(status, 301 | 302 | 303) && cur_method.eq_ignore_ascii_case("POST") {
                    cur_method = "GET".to_string();
                    cur_body = None;
                }
                current = next;
                continue;
            }
        }
        return Ok((status, resp_body));
    }
    Err(std::io::Error::new(std::io::ErrorKind::Other, "too many redirects"))
}

/// 청크 인코딩된 본문을 16KB 단위로 읽어 `on_slice` 에 넘긴다.
fn stream_chunked<R: BufRead, F>(
    reader: &mut R,
    cap: Option<u64>,
    strict_eof: bool,
    mut on_slice: F,
) -> std::io::Result<u64>
where
    F: FnMut(&[u8]) -> std::io::Result<()>,
{
    let mut total: u64 = 0;
    let mut buf = [0u8; 16384];
    loop {
        let szline = read_line_capped(reader, 1024)?;
        if szline.is_empty() {
            if strict_eof {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated chunked body",
                ));
            }
            break;
        }
        let sz_str = szline
            .trim_end_matches(['\r', '\n'])
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        if sz_str.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid chunk size",
            ));
        }
        let sz = usize::from_str_radix(sz_str, 16).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid chunk size")
        })?;
        if sz == 0 {
            loop {
                let tl = read_line_capped(reader, 1024)?;
                if tl.is_empty() || tl.trim_end_matches(['\r', '\n']).is_empty() {
                    break;
                }
            }
            break;
        }
        if let Some(c) = cap {
            if total.saturating_add(sz as u64) > c {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "too large",
                ));
            }
        }
        let mut left = sz;
        while left > 0 {
            let want = buf.len().min(left);
            reader.read_exact(&mut buf[..want])?;
            on_slice(&buf[..want])?;
            left -= want;
        }
        total += sz as u64;
        let crlf = read_line_capped(reader, 16)?;
        if !crlf.trim_end_matches(['\r', '\n']).is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "malformed chunk terminator",
            ));
        }
    }
    Ok(total)
}

fn read_chunked_body(reader: &mut impl BufRead, cap: u64) -> std::io::Result<Vec<u8>> {
    let mut body = Vec::new();
    stream_chunked(reader, Some(cap), true, |slice| {
        body.extend_from_slice(slice);
        Ok(())
    })?;
    Ok(body)
}

fn read_body_full(
    ureader: &mut impl BufRead,
    ucl: Option<u64>,
    uchunked: bool,
) -> std::io::Result<Vec<u8>> {
    const GET_CAP: u64 = 128 * 1024 * 1024;
    let mut body = Vec::new();
    let mut buf = vec![0u8; 16384];
    if let Some(cl) = ucl {
        if cl > GET_CAP {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "too large"));
        }
        body.resize(cl as usize, 0);
        ureader.read_exact(&mut body)?;
    } else if uchunked {
        stream_chunked(ureader, Some(GET_CAP), false, |slice| {
            body.extend_from_slice(slice);
            Ok(())
        })?;
    } else {
        loop {
            let n = ureader.read(&mut buf)?;
            if n == 0 {
                return Ok(body);
            }
            if body.len() as u64 + n as u64 > GET_CAP {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "too large"));
            }
            body.extend_from_slice(&buf[..n]);
        }
    }
    Ok(body)
}

fn cmd_update(_args: &[String]) {
    println!("current  : {}", VERSION);
    let latest = match http_get(&format!("https://api.github.com/repos/{}/releases/latest", REPO)) {
        Ok((200, body)) => serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| v.get("tag_name").and_then(|t| t.as_str()).map(str::to_string)),
        Ok((status, _)) => {
            eprintln!("GitHub API returned HTTP {}", status);
            None
        }
        Err(e) => {
            eprintln!("could not reach GitHub: {}", e);
            None
        }
    };
    let latest = match latest {
        Some(l) => l,
        None => {
            eprintln!(
                "run the installer instead: curl -sSf https://raw.githubusercontent.com/{}/main/install.sh | bash",
                REPO
            );
            std::process::exit(1);
        }
    };
    let latest_ver = latest.trim_start_matches('v').to_string();
    println!("latest   : {}", latest_ver);
    if latest_ver == VERSION {
        println!("✓ already up to date");
        return;
    }
    let asset = match asset_name() {
        Some(a) => a,
        None => {
            eprintln!(
                "no prebuilt binary for {}/{} — build from source: cargo install --git https://github.com/{}",
                std::env::consts::OS,
                std::env::consts::ARCH,
                REPO
            );
            std::process::exit(1);
        }
    };
    let url = format!("https://github.com/{}/releases/download/{}/{}", REPO, latest, asset);
    print!("downloading {} … ", asset);
    let _ = std::io::Write::flush(&mut std::io::stdout());
    let body = match http_get(&url) {
        Ok((200, body)) => body,
        Ok((status, _)) => {
            println!("HTTP {}", status);
            eprintln!(
                "download failed — re-run the installer: curl -sSf https://raw.githubusercontent.com/{}/main/install.sh | bash",
                REPO
            );
            std::process::exit(1);
        }
        Err(e) => {
            println!();
            eprintln!("download failed: {}", e);
            std::process::exit(1);
        }
    };
    println!("{} bytes", body.len());
    // 실행 파일 매직 확인(HTML 오류 페이지를 바이너리로 설치하는 사고 방지)
    let is_exec = body.starts_with(&[0x7f, b'E', b'L', b'F'])
        || body.starts_with(&[0xcf, 0xfa, 0xed, 0xfe])
        || body.starts_with(&[0xca, 0xfe, 0xba, 0xbe]);
    if !is_exec {
        eprintln!("downloaded file is not an executable — aborting");
        std::process::exit(1);
    }
    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(e) => {
            eprintln!("cannot locate my own binary: {}", e);
            std::process::exit(1);
        }
    };
    let tmp = exe.with_extension("new");
    if let Err(e) = std::fs::write(&tmp, &body) {
        eprintln!("could not write {}: {}", tmp.display(), e);
        std::process::exit(1);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755));
    }
    if let Err(e) = std::fs::rename(&tmp, &exe) {
        eprintln!("could not replace {}: {}", exe.display(), e);
        let _ = std::fs::remove_file(&tmp);
        std::process::exit(1);
    }
    if service_active() {
        match systemctl(&["--user", "restart", SERVICE_NAME]) {
            Some(o) if o.status.success() => println!("✓ service restarted"),
            Some(o) => eprintln!("⚠ service restart failed: {}", String::from_utf8_lossy(&o.stderr).trim()),
            None => {}
        }
    }
    println!("✓ updated {} → {}", VERSION, latest);
}

// ---------------------------------------------------------------------------
// login
// ---------------------------------------------------------------------------

fn cmd_login(args: &[String]) {
    let key = if let Some(k) = flag_value(args, "--key") {
        k
    } else if let Some(k) = std::env::var("VIBE_PROXY_API_KEY").ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
        k
    } else {
        println!("Paste your Mistral Vibe API key (input hidden, Enter to save):");
        let no_echo = tty::NoEcho::enter();
        let mut line = String::new();
        if std::io::stdin().read_line(&mut line).is_err() || line.trim().is_empty() {
            drop(no_echo); // process::exit 은 drop 을 안 돌린다
            eprintln!("no key entered — nothing saved");
            std::process::exit(1);
        }
        drop(no_echo);
        println!();
        line.trim().to_string()
    };
    if key.trim().is_empty() {
        eprintln!("empty key — nothing saved");
        std::process::exit(1);
    }
    let path = key_file_path();
    if let Err(e) = write_private(&path, format!("{}\n", key.trim()).as_bytes()) {
        eprintln!("failed to write {}: {}", path.display(), e);
        std::process::exit(1);
    }
    println!("✓ key saved to {} (mode 600)", path.display());
    println!("  requests without an Authorization header now use this key.");
}

// ---------------------------------------------------------------------------
// provider — 설치된 에이전트를 감지해 vibe-proxy 를 쓰도록 설정한다
//   vibe-proxy provider                   TUI: 에이전트 → 모델 선택
//   vibe-proxy provider list              비대화형: 감지 결과·수동 설정법
//   vibe-proxy provider <agent> <model>   바로 적용 (스크립트·테스트용)
// 설정 파일은 고치기 전에 <파일>.bak-vibe-proxy-<날짜> 로 남기고, 형식이 다른
// 파일(JSONC·TOML·YAML)은 줄 단위로 최소한만 바꿔 사용자의 서식을 지킨다.
// ---------------------------------------------------------------------------

/// 지원 에이전트: (id, 표시 이름, base URL 뒤에 붙는 경로). 순서가 메뉴 순서다.
/// 각 에이전트에 모델을 누적 적용한다 — 여러 모델을 등록하면 에이전트의 모델
/// 피커에 전부 뜬다(OpenCode·pi·OpenClaw·DSH·Codex·Claude Code). goose·Hermes 는
/// 설정에 모델 목록 필드가 없어 피커가 서버(/v1/models)에서 목록을 가져온다 —
/// 프록시가 전체 목록을 제공하므로 누적과 같은 효과가 난다.
const AGENTS: &[(&str, &str, &str)] = &[
    ("claude", "Claude Code", "/claude"), // Anthropic Messages API 번역 라우트
    ("codex", "Codex CLI", "/codex/v1"),  // OpenAI Responses API (Mistral 내장)
    ("opencode", "OpenCode", "/openai/v1"),
    ("pi", "pi", "/openai/v1"),
    ("goose", "Goose", "/openai"), // goose 가 /v1/chat/completions 를 붙인다
    ("hermes", "Hermes Agent", "/openai/v1"),
    ("openclaw", "OpenClaw", "/openai/v1"),
    ("dsh", "DeepSeek Harness", "/openai/v1"),
];

fn agent_base(id: &str, base: &str) -> String {
    let suffix = AGENTS.iter().find(|a| a.0 == id).map(|a| a.2).unwrap_or("");
    format!("{}{}", base.trim_end_matches('/'), suffix)
}

fn agent_name<'a>(id: &'a str) -> &'a str {
    AGENTS.iter().find(|a| a.0 == id).map(|a| a.1).unwrap_or(id)
}

fn xdg_config(home: &Path) -> PathBuf {
    std::env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".config"))
}

/// 에이전트의 설정 디렉터리 — 있으면 설치된 것으로 본다.
fn agent_dir(home: &Path, id: &str) -> PathBuf {
    match id {
        "claude" => home.join(".claude"),
        "codex" => home.join(".codex"),
        "opencode" => xdg_config(home).join("opencode"),
        "pi" => home.join(".pi").join("agent"),
        "goose" => xdg_config(home).join("goose"),
        "hermes" => home.join(".hermes"),
        "openclaw" => home.join(".openclaw"),
        "dsh" => home.join(".dsh"),
        _ => home.join(".none"),
    }
}

fn on_path(bin: &str) -> bool {
    std::env::var("PATH")
        .map(|p| p.split(':').any(|d| !d.is_empty() && Path::new(d).join(bin).is_file()))
        .unwrap_or(false)
}

fn agent_installed(home: &Path, id: &str) -> bool {
    agent_dir(home, id).exists() || on_path(id)
}

fn claude_settings(home: &Path) -> PathBuf {
    home.join(".claude").join("settings.json")
}

fn codex_config(home: &Path) -> PathBuf {
    home.join(".codex").join("config.toml")
}

/// opencode.json 이나 opencode.jsonc 중 있는 쪽(둘 다 없으면 .json).
fn opencode_config(home: &Path) -> PathBuf {
    let dir = agent_dir(home, "opencode");
    for name in ["opencode.json", "opencode.jsonc"] {
        let p = dir.join(name);
        if p.exists() {
            return p;
        }
    }
    dir.join("opencode.json")
}

fn pi_models(home: &Path) -> PathBuf {
    agent_dir(home, "pi").join("models.json")
}

fn pi_settings(home: &Path) -> PathBuf {
    agent_dir(home, "pi").join("settings.json")
}

fn goose_config(home: &Path) -> PathBuf {
    agent_dir(home, "goose").join("config.yaml")
}

fn hermes_config(home: &Path) -> PathBuf {
    agent_dir(home, "hermes").join("config.yaml")
}

fn openclaw_config(home: &Path) -> PathBuf {
    agent_dir(home, "openclaw").join("openclaw.json")
}

/// llm-pi-ai 엔트리가 있는 DSH 프로파일 패치 파일들(web·headless·tui …).
fn dsh_patches(home: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = Vec::new();
    let profiles = agent_dir(home, "dsh").join("profiles");
    if let Ok(rd) = std::fs::read_dir(&profiles) {
        for e in rd.flatten() {
            let p = e.path().join("cordis.patch.yml");
            if std::fs::read_to_string(&p).map(|t| t.contains("- id: llm-pi-ai")).unwrap_or(false) {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

/// 건드리는 설정 파일 목록 — 목록 표시·적용 결과에 쓴다.
fn agent_config_files(home: &Path, id: &str) -> Vec<PathBuf> {
    match id {
        "claude" => vec![claude_settings(home)],
        "codex" => vec![codex_config(home)],
        "opencode" => vec![opencode_config(home)],
        "pi" => vec![pi_models(home), pi_settings(home)],
        "goose" => vec![goose_config(home)],
        "hermes" => vec![hermes_config(home)],
        "openclaw" => vec![openclaw_config(home)],
        "dsh" => dsh_patches(home),
        _ => Vec::new(),
    }
}

/// 적용 결과 하나: 쓴 파일과 그 직전 사본.
struct Written {
    path: PathBuf,
    backup: Option<PathBuf>,
}

fn invalid(msg: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg)
}

/// UTC 날짜시각(YYYYMMDD-HHMMSS) — 백업 파일 이름용. 달력 계산은 Hinnant 의 알고리즘.
fn timestamp() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let (days, rem) = (secs / 86400, secs % 86400);
    let z = days as i64 + 719468;
    let (era, doe) = (z.div_euclid(146097), z.rem_euclid(146097));
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        if m <= 2 { y + 1 } else { y },
        m,
        d,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

/// 파일을 쓰기 전에 원본을 <파일>.bak-vibe-proxy-<날짜시각> 으로 남긴다(내용이 같으면 안 남김).
fn write_text_backup(path: &Path, text: &str) -> std::io::Result<Written> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut backup = None;
    if path.exists() {
        let old = std::fs::read(path)?;
        if old != text.as_bytes() {
            // 같은 초에 두 번 바꾸면 이름이 겹쳐 원본 백업을 덮어쓴다 — 번호를 붙여 피한다
            let stem = format!("{}.bak-vibe-proxy-{}", path.display(), timestamp());
            let mut b = PathBuf::from(&stem);
            let mut n = 1;
            while b.exists() {
                b = PathBuf::from(format!("{}-{}", stem, n));
                n += 1;
            }
            std::fs::copy(path, &b)?;
            backup = Some(b);
        }
    }
    std::fs::write(path, text)?;
    Ok(Written { path: path.to_path_buf(), backup })
}

fn join_lines(lines: &[String]) -> String {
    let mut out = lines.join("\n");
    out.push('\n');
    out
}

fn read_json_object(path: &Path) -> std::io::Result<Map<String, Value>> {
    match std::fs::read_to_string(path) {
        Ok(s) => match serde_json::from_str::<Value>(&s) {
            Ok(Value::Object(m)) => Ok(m),
            Ok(_) | Err(_) => Err(invalid(format!(
                "{} is not a JSON object — vibe-proxy refuses to guess, edit it by hand",
                path.display()
            ))),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Map::new()),
        Err(e) => Err(e),
    }
}

fn write_json_backup(path: &Path, obj: &Map<String, Value>) -> std::io::Result<Written> {
    let mut text = serde_json::to_string_pretty(&Value::Object(obj.clone()))
        .map_err(|e| invalid(format!("{}", e)))?;
    text.push('\n');
    write_text_backup(path, &text)
}

/// 객체 안의 객체를 얻는다(없거나 객체가 아니면 빈 객체로 교체).
fn object_mut<'a>(obj: &'a mut Map<String, Value>, key: &str) -> &'a mut Map<String, Value> {
    let e = obj.entry(key.to_string()).or_insert_with(|| Value::Object(Map::new()));
    if !e.is_object() {
        *e = Value::Object(Map::new());
    }
    e.as_object_mut().unwrap()
}

/// 객체 안의 배열을 얻는다(없거나 배열이 아니면 빈 배열로 교체).
fn array_mut<'a>(obj: &'a mut Map<String, Value>, key: &str) -> &'a mut Vec<Value> {
    let e = obj.entry(key.to_string()).or_insert_with(|| Value::Array(Vec::new()));
    if !e.is_array() {
        *e = Value::Array(Vec::new());
    }
    e.as_array_mut().unwrap()
}

/// 모델 배열 누적: 같은 id 의 엔트리는 빼고 끝에 넣는다(최신이 마지막).
fn merge_by_id(arr: &mut Vec<Value>, id: &str, entry: Value) {
    arr.retain(|m| m.get("id").and_then(Value::as_str) != Some(id));
    arr.push(entry);
}

fn read_trimmed(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

// ---- JSONC(주석·뒤쉼표 허용) 최소 스캐너 — opencode.json 용 ----------------------

/// 객체 멤버 하나의 위치: key 시작, 값 시작·끝.
struct Member {
    key: String,
    key_start: usize,
    value_start: usize,
    value_end: usize,
}

struct Js<'a> {
    s: &'a [u8],
    i: usize,
}

impl<'a> Js<'a> {
    fn new(s: &'a str) -> Self {
        Js { s: s.as_bytes(), i: 0 }
    }

    fn skip_ws(&mut self) {
        loop {
            while self.i < self.s.len() && self.s[self.i].is_ascii_whitespace() {
                self.i += 1;
            }
            if self.s[self.i..].starts_with(b"//") {
                while self.i < self.s.len() && self.s[self.i] != b'\n' {
                    self.i += 1;
                }
            } else if self.s[self.i..].starts_with(b"/*") {
                self.i += 2;
                while self.i < self.s.len() && !self.s[self.i..].starts_with(b"*/") {
                    self.i += 1;
                }
                self.i = (self.i + 2).min(self.s.len());
            } else {
                return;
            }
        }
    }

    /// 따옴표 위치에서 닫는 따옴표 뒤로.
    fn skip_string(&mut self) {
        self.i += 1;
        while self.i < self.s.len() {
            match self.s[self.i] {
                b'\\' => self.i += 2,
                b'"' => {
                    self.i += 1;
                    return;
                }
                _ => self.i += 1,
            }
        }
    }

    /// 값 시작 위치에서 값 끝 위치로.
    fn value_end(&mut self) -> usize {
        match self.s.get(self.i) {
            Some(b'"') => {
                self.skip_string();
                self.i
            }
            Some(b'{') | Some(b'[') => {
                let mut depth = 0usize;
                loop {
                    self.skip_ws();
                    match self.s.get(self.i) {
                        None => return self.i,
                        Some(b'"') => self.skip_string(),
                        Some(b'{') | Some(b'[') => {
                            depth += 1;
                            self.i += 1;
                        }
                        Some(b'}') | Some(b']') => {
                            depth -= 1;
                            self.i += 1;
                            if depth == 0 {
                                return self.i;
                            }
                        }
                        _ => self.i += 1,
                    }
                }
            }
            _ => {
                while self.i < self.s.len()
                    && !matches!(self.s[self.i], b',' | b'}' | b']')
                    && !self.s[self.i].is_ascii_whitespace()
                {
                    self.i += 1;
                }
                self.i
            }
        }
    }

    /// s[open] == '{' 인 객체의 멤버들을 훑는다.
    fn members(&mut self, open: usize) -> Option<Vec<Member>> {
        if self.s.get(open) != Some(&b'{') {
            return None;
        }
        self.i = open + 1;
        let mut out = Vec::new();
        loop {
            self.skip_ws();
            match self.s.get(self.i) {
                Some(b'}') => return Some(out),
                Some(b'"') => {}
                _ => return None,
            }
            let ks = self.i;
            self.skip_string();
            let key: String = serde_json::from_slice(&self.s[ks..self.i]).unwrap_or_default();
            self.skip_ws();
            if self.s.get(self.i) != Some(&b':') {
                return None;
            }
            self.i += 1;
            self.skip_ws();
            let value_start = self.i;
            let value_end = self.value_end();
            out.push(Member { key, key_start: ks, value_start, value_end });
            self.skip_ws();
            match self.s.get(self.i) {
                Some(b',') => self.i += 1,
                Some(b'}') => return Some(out),
                _ => return None,
            }
        }
    }
}

/// 루트 객체의 여는 괄호 위치.
fn jsonc_root(text: &str) -> Option<usize> {
    let mut js = Js::new(text);
    js.skip_ws();
    if js.s.get(js.i) == Some(&b'{') {
        Some(js.i)
    } else {
        None
    }
}

fn jsonc_find(text: &str, path: &[&str]) -> Option<Member> {
    let mut open = jsonc_root(text)?;
    for (n, key) in path.iter().enumerate() {
        let members = Js::new(text).members(open)?;
        let m = members.into_iter().find(|m| m.key == *key)?;
        if n + 1 < path.len() {
            open = m.value_start;
        } else {
            return Some(m);
        }
    }
    None
}

fn jsonc_get_string(text: &str, path: &[&str]) -> Option<String> {
    let m = jsonc_find(text, path)?;
    serde_json::from_slice::<Value>(text.as_bytes()[m.value_start..m.value_end].as_ref())
        .ok()?
        .as_str()
        .map(str::to_string)
}

/// path 위치의 객체를 Map 으로. 없거나 객체가 아니면 None.
fn jsonc_get_object(text: &str, path: &[&str]) -> Option<Map<String, Value>> {
    let m = jsonc_find(text, path)?;
    serde_json::from_slice::<Value>(text.as_bytes()[m.value_start..m.value_end].as_ref())
        .ok()?
        .as_object()
        .cloned()
}

/// JSONC 텍스트에서 path 위치의 값을 new_value(원문 그대로)로 바꾼다. 없으면
/// 해당 객체에 멤버로 넣는다(중간 객체가 없으면 빈 객체로 만든다). 루트가 객체가 아니면 None.
fn jsonc_set(text: &str, path: &[&str], new_value: &str) -> Option<String> {
    let mut s = text.to_string();
    let mut open = jsonc_root(&s)?;
    for key in &path[..path.len() - 1] {
        let found = Js::new(&s).members(open)?.into_iter().find(|m| m.key == *key);
        open = match found {
            Some(m) if s.as_bytes()[m.value_start] == b'{' => m.value_start,
            Some(_) => return None, // 중간이 객체가 아니다 — 건드리지 않는다
            None => {
                let at = open + 1;
                s.insert_str(at, &format!("\n  \"{}\": {{}},", key));
                at + s[at..].find('{')?
            }
        };
    }
    let last = path[path.len() - 1];
    let found = Js::new(&s).members(open)?.into_iter().find(|m| m.key == last);
    match found {
        Some(m) => s.replace_range(m.value_start..m.value_end, new_value),
        None => s.insert_str(open + 1, &format!("\n    \"{}\": {},", last, new_value)),
    }
    Some(s)
}

/// path 위치의 멤버를(키·값·쉼표까지) 지운다. 없으면 None.
fn jsonc_remove(text: &str, path: &[&str]) -> Option<String> {
    let mut s = text.to_string();
    let mut open = jsonc_root(&s)?;
    for key in &path[..path.len() - 1] {
        let m = Js::new(&s).members(open)?.into_iter().find(|m| m.key == *key)?;
        if s.as_bytes()[m.value_start] != b'{' {
            return None;
        }
        open = m.value_start;
    }
    let m = Js::new(&s).members(open)?.into_iter().find(|m| m.key == path[path.len() - 1])?;
    let bytes = s.as_bytes();
    let mut end = m.value_end;
    // 줄 앞의 들여쓰기와 바로 앞 줄바꿈까지 지워 빈 줄이 남지 않게 한다
    let mut start = m.key_start;
    while start > open + 1 && (bytes[start - 1] == b' ' || bytes[start - 1] == b'\t') {
        start -= 1;
    }
    if start > open + 1 && bytes[start - 1] == b'\n' {
        start -= 1;
    }
    let mut rest = Js::new(&s);
    rest.i = end;
    rest.skip_ws();
    if bytes.get(rest.i) == Some(&b',') {
        end = rest.i + 1; // 뒤쪽 쉼표까지
    } else {
        // 마지막 멤버: 앞쪽 쉼표를 지운다(공백·주석 건너뛰기)
        while start > open + 1 {
            let b = bytes[start - 1];
            if b.is_ascii_whitespace() {
                start -= 1;
            } else if bytes[..start].ends_with(b"*/") {
                start = s[..start - 2].rfind("/*")?;
            } else if b == b',' {
                start -= 1;
                break;
            } else {
                break;
            }
        }
        s.replace_range(start..end, "");
        return Some(s);
    }
    s.replace_range(start..end, "");
    Some(s)
}

// ---- TOML 최소 편집 — codex config.toml 용 --------------------------------------

/// `key = …` 줄의 key(테이블 헤더·주석·빈 줄은 None).
fn toml_line_key(line: &str) -> Option<&str> {
    let t = line.trim_start();
    if t.starts_with('#') || t.starts_with('[') {
        return None;
    }
    let (k, rest) = t.split_once('=')?;
    let k = k.trim();
    if k.is_empty() || k.contains(' ') || rest.trim_start().starts_with('=') {
        return None;
    }
    Some(k)
}

fn toml_first_table(lines: &[String]) -> usize {
    lines.iter().position(|l| l.trim_start().starts_with('[')).unwrap_or(lines.len())
}

/// 최상위 `key = …` 줄을 바꾸거나, 없으면 첫 `[table]` 앞에 넣는다.
fn toml_set_top(text: &str, key: &str, value: &str) -> String {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    let limit = toml_first_table(&lines);
    let line = format!("{} = {}", key, value);
    if let Some(i) = (0..limit).find(|&i| toml_line_key(&lines[i]) == Some(key)) {
        let indent: String = lines[i].chars().take_while(|c| *c == ' ' || *c == '\t').collect();
        lines[i] = format!("{}{}", indent, line);
    } else {
        lines.insert(limit, line);
    }
    join_lines(&lines)
}

fn toml_get_top(text: &str, key: &str) -> Option<String> {
    text.lines()
        .take_while(|l| !l.trim_start().starts_with('['))
        .find(|l| toml_line_key(l) == Some(key))
        .map(|l| l.split_once('=').unwrap().1.trim().trim_matches('"').to_string())
}

/// 최상위 `key = …` 줄을 지운다(첫 [table] 앞에서만 찾는다).
fn toml_remove_top(text: &str, key: &str) -> String {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    let limit = toml_first_table(&lines);
    if let Some(i) = (0..limit).find(|&i| toml_line_key(&lines[i]) == Some(key)) {
        lines.remove(i);
    }
    join_lines(&lines)
}

/// `[header]` 테이블을 통째로 바꾸거나 없으면 끝에 추가한다.
fn toml_set_table(text: &str, header: &str, body: &str) -> String {
    let want = format!("[{}]", header);
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    let repl: Vec<String> = std::iter::once(want.clone()).chain(body.lines().map(str::to_string)).collect();
    let repl_len = repl.len();
    match lines.iter().position(|l| l.trim() == want) {
        Some(i) => {
            let end = (i + 1..lines.len())
                .find(|&j| lines[j].trim_start().starts_with('['))
                .unwrap_or(lines.len());
            lines.splice(i..end, repl);
            let after = i + repl_len;
            if lines.get(after).map(|l| l.trim_start().starts_with('[')).unwrap_or(false) {
                lines.insert(after, String::new());
            }
        }
        None => {
            if lines.last().map(|l| !l.is_empty()).unwrap_or(false) {
                lines.push(String::new());
            }
            lines.extend(repl);
        }
    }
    join_lines(&lines)
}

// ---- YAML 최소 편집 — goose·hermes config.yaml, DSH 패치용 -----------------------

fn yaml_indent(line: &str) -> usize {
    line.chars().take_while(|c| *c == ' ').count()
}

/// `key:` 또는 `key: value` 줄의 key(리스트 항목·주석은 None).
fn yaml_key(line: &str) -> Option<&str> {
    let t = line.trim_start();
    if t.starts_with('#') || t.starts_with('-') {
        return None;
    }
    let (k, _) = t.split_once(':')?;
    let k = k.trim();
    if k.is_empty() || k.contains(' ') {
        None
    } else {
        Some(k)
    }
}

fn yaml_quote(v: &str) -> String {
    if v.is_empty() || v.contains(':') || v.contains('#') || v.starts_with(' ') {
        format!("\"{}\"", v.replace('"', "\\\""))
    } else {
        v.to_string()
    }
}

/// 최상위 `key: value` 줄을 바꾸거나 없으면 끝에 넣는다.
fn yaml_set_top(text: &str, key: &str, value: &str) -> String {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    let line = format!("{}: {}", key, yaml_quote(value));
    match lines.iter().position(|l| yaml_key(l) == Some(key) && yaml_indent(l) == 0) {
        Some(i) => lines[i] = line,
        None => {
            if lines.last().map(|l| !l.is_empty()).unwrap_or(false) {
                lines.push(String::new());
            }
            lines.push(line);
        }
    }
    join_lines(&lines)
}

/// `parent:` 블록(자식 들여쓰기 2) 안의 `key: value` 를 바꾼다. 없고 create 면 블록 끝에
/// 넣는다(부모가 없으면 만든다). create 가 아니면 있을 때만 바꾼다.
fn yaml_set_nested(text: &str, parent: &str, key: &str, value: &str, create: bool) -> String {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    let start = match lines.iter().position(|l| yaml_key(l) == Some(parent) && yaml_indent(l) == 0) {
        Some(s) => s,
        None if !create => return join_lines(&lines),
        None => {
            if lines.last().map(|l| !l.is_empty()).unwrap_or(false) {
                lines.push(String::new());
            }
            lines.push(format!("{}:", parent));
            lines.len() - 1
        }
    };
    let end = (start + 1..lines.len())
        .find(|&i| !lines[i].trim().is_empty() && yaml_indent(&lines[i]) == 0)
        .unwrap_or(lines.len());
    let line = format!("  {}: {}", key, yaml_quote(value));
    match (start + 1..end).find(|&i| yaml_key(&lines[i]) == Some(key)) {
        Some(i) => lines[i] = line,
        None if create => lines.insert(end, line),
        None => {}
    }
    join_lines(&lines)
}

/// 최상위 `key: value` 줄을 지운다.
fn yaml_remove_top(text: &str, key: &str) -> String {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    if let Some(i) = lines.iter().position(|l| yaml_key(l) == Some(key) && yaml_indent(l) == 0) {
        lines.remove(i);
    }
    join_lines(&lines)
}

/// `parent:` 블록 안의 `key:` 줄을 지운다.
fn yaml_remove_nested(text: &str, parent: &str, key: &str) -> String {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    if let Some(start) = lines.iter().position(|l| yaml_key(l) == Some(parent) && yaml_indent(l) == 0) {
        let end = (start + 1..lines.len())
            .find(|&i| !lines[i].trim().is_empty() && yaml_indent(&lines[i]) == 0)
            .unwrap_or(lines.len());
        if let Some(i) = (start + 1..end).find(|&i| yaml_key(&lines[i]) == Some(key)) {
            lines.remove(i);
        }
    }
    join_lines(&lines)
}

fn yaml_get_top(text: &str, key: &str) -> Option<String> {
    text.lines()
        .find(|l| yaml_key(l) == Some(key) && yaml_indent(l) == 0)
        .map(|l| yaml_unquote(l.split_once(':').unwrap().1.trim()))
}

fn yaml_get_nested(text: &str, parent: &str, key: &str) -> Option<String> {
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.iter().position(|l| yaml_key(l) == Some(parent) && yaml_indent(l) == 0)?;
    let end = (start + 1..lines.len())
        .find(|&i| !lines[i].trim().is_empty() && yaml_indent(lines[i]) == 0)
        .unwrap_or(lines.len());
    lines[start + 1..end]
        .iter()
        .find(|l| yaml_key(l) == Some(key))
        .map(|l| yaml_unquote(l.split_once(':').unwrap().1.trim()))
}

fn yaml_unquote(v: &str) -> String {
    let v = v.trim();
    if v.len() >= 2 && ((v.starts_with('"') && v.ends_with('"')) || (v.starts_with('\'') && v.ends_with('\''))) {
        v[1..v.len() - 1].to_string()
    } else {
        v.to_string()
    }
}

/// `- id: <id>` 엔트리의 줄 범위 [start, end) — 다음 `- id:` 전까지.
fn entry_span(lines: &[String], id: &str) -> Option<(usize, usize)> {
    let start = lines.iter().position(|l| l == &format!("- id: {}", id))?;
    let end = (start + 1..lines.len())
        .find(|&i| lines[i].starts_with("- id:"))
        .unwrap_or(lines.len());
    Some((start, end))
}

/// DSH 프로파일 패치(cordis.patch.yml): llm-pi-ai 의 providers 에 vibe-proxy 블록을
/// 넣고(있으면 통째로 교체), agent-default-model 의 provider/model 을 바꾼다.
/// 엔트리 구조가 다르면 None(건드리지 않음).
fn dsh_patch(text: &str, provider_block: &str, model: &str, effort: Option<&str>) -> Option<String> {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    let (s, e) = entry_span(&lines, "llm-pi-ai")?;
    // 보통 `    providers:` 다음에 중첩 키가 오고, 비어 있으면 `    providers: {}` 한 줄이다
    let prov = (s..e).find(|&i| lines[i] == "    providers:" || lines[i].trim_end() == "    providers: {}")?;
    let block: Vec<String> = provider_block.lines().map(str::to_string).collect();
    if lines[prov].trim_end() == "    providers: {}" {
        lines[prov] = "    providers:".to_string();
    }
    match (prov + 1..e).find(|&i| lines[i].starts_with("      vibe-proxy:")) {
        Some(i) => {
            let bend = (i + 1..e)
                .find(|&j| !lines[j].trim().is_empty() && yaml_indent(&lines[j]) <= 6)
                .unwrap_or(e);
            lines.splice(i..bend, block);
        }
        None => {
            lines.splice(prov + 1..prov + 1, block);
        }
    }
    dsh_set_default(&join_lines(&lines), Some("vibe-proxy"), Some(model), effort)
}

// ---- 에이전트별 적용·상태 ----------------------------------------------------------

/// codex 모델 카탈로그 경로 — config.toml 과 같은 디렉터리(~/.codex/vibe-proxy-models.json).
/// codex 의 /model 피커는 model_catalog_json 이 가리키는 이 파일의 항목을 나열한다.
fn codex_catalog_path(home: &Path) -> PathBuf {
    let dir = codex_config(home)
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| home.join(".codex"));
    dir.join("vibe-proxy-models.json")
}

/// `codex debug models` — codex 가 번들로 든 카탈로그(실패하면 None).
fn codex_bundled_catalog() -> Option<Value> {
    let out = std::process::Command::new("codex")
        .args(["debug", "models"])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let v: Value = serde_json::from_slice(&out.stdout).ok()?;
    let has = v.get("models").and_then(Value::as_array).map(|a| !a.is_empty()).unwrap_or(false);
    has.then_some(v)
}

/// 카탈로그의 vibe-proxy 항목 하나. shell_type·model_messages(에이전트 프롬프트)는
/// 번들 항목에서 가져온다 — 없으면 codex 가 프롬프트 없이 돌아가니 번들이 있을 때만 쓴다.
fn codex_catalog_entry(m: &ModelInfo, tpl: &Value) -> Value {
    let mut e = Map::new();
    e.insert("slug".into(), json!(m.id));
    e.insert("display_name".into(), json!(format!("{} (vibe-proxy)", m.name)));
    e.insert("description".into(), json!("Mistral Vibe model served by vibe-proxy"));
    if !m.reasoning.is_empty() {
        e.insert("default_reasoning_level".into(), json!(m.reasoning.last()));
    }
    // codex 는 이 필드가 없으면 카탈로그 파싱을 거부한다 — 추론 없는 모델은 빈 배열
    let levels: Vec<Value> = m
        .reasoning
        .iter()
        .map(|l| json!({ "effort": l, "description": format!("{} reasoning", l) }))
        .collect();
    e.insert("supported_reasoning_levels".into(), Value::Array(levels));
    e.insert("shell_type".into(), tpl.get("shell_type").cloned().unwrap_or(json!("unified_exec")));
    e.insert("visibility".into(), json!("list"));
    e.insert("supported_in_api".into(), json!(true));
    e.insert("priority".into(), json!(0)); // 피커에서 번들(gpt-*)보다 위에
    if let Some(c) = m.context {
        e.insert("context_window".into(), json!(c));
    }
    e.insert("support_verbosity".into(), json!(false));
    e.insert("truncation_policy".into(), json!({ "mode": "bytes", "limit": 10000 }));
    e.insert("experimental_supported_tools".into(), json!([]));
    e.insert("availability_nux".into(), Value::Null);
    e.insert("upgrade".into(), Value::Null);
    e.insert("default_verbosity".into(), Value::Null);
    e.insert("apply_patch_tool_type".into(), Value::Null);
    e.insert("model_messages".into(), tpl.get("model_messages").cloned().unwrap_or(json!({ "instructions_template": "" })));
    e.insert("x_vibe_proxy".into(), json!(true)); // 다음 적용 때 우리 항목을 찾는 표시
    Value::Object(e)
}

/// 카탈로그 병합: 번들 항목(codex debug models, 없으면 기존 파일의 것) + vibe-proxy 항목 누적.
/// 번들 소스가 아예 없으면 None — model_catalog_json 을 안 쓰고 요청은 이름으로 그대로 간다.
fn codex_merge_catalog(path: &Path, bundled: Option<&Value>, m: &ModelInfo) -> Option<Value> {
    let existing = std::fs::read(path).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok());
    let prev: Vec<Value> = existing
        .as_ref()
        .and_then(|v| v.get("models"))
        .and_then(Value::as_array)
        .map(|a| a.to_vec())
        .unwrap_or_default();
    let ours: Vec<Value> = prev
        .iter()
        .filter(|e| e.get("x_vibe_proxy").and_then(Value::as_bool) == Some(true))
        .cloned()
        .collect();
    let bundled_models: Vec<Value> = match bundled {
        Some(b) => b.get("models")?.as_array()?.clone(),
        None => prev
            .iter()
            .filter(|e| e.get("x_vibe_proxy").and_then(Value::as_bool) != Some(true))
            .cloned()
            .collect(),
    };
    let tpl = bundled_models.first()?.clone();
    let mut models = bundled_models;
    for e in ours.into_iter().filter(|e| e.get("slug").and_then(Value::as_str) != Some(m.id.as_str())) {
        models.push(e);
    }
    models.push(codex_catalog_entry(m, &tpl));
    Some(json!({ "models": models }))
}

/// 적용 한 건의 입력: 고른 모델(캐시의 메타데이터 포함)·고른 reasoning level·base·키.
struct Setup<'a> {
    model: &'a ModelInfo,
    level: Option<&'a str>,
    base: &'a str,
    key: Option<&'a str>,
}

/// pi 의 thinkingLevelMap: pi 의 단계(off·minimal·low·medium·high)마다 API 값을 적고,
/// 지원하지 않는 단계는 null. xhigh·max 는 pi 가 안 쓴다.
fn pi_thinking_level_map(levels: &[String]) -> Value {
    let mut m = Map::new();
    m.insert("off".into(), if levels.iter().any(|l| l == "none") { json!("none") } else { Value::Null });
    for l in ["minimal", "low", "medium", "high"] {
        m.insert(l.into(), if levels.iter().any(|x| x == l) { json!(l) } else { Value::Null });
    }
    Value::Object(m)
}

/// DSH 의 reasoningEfforts: `'off': null` 은 "끔"을 뜻하고 나머지는 API 값.
fn dsh_reasoning_efforts(levels: &[String]) -> String {
    let mut out = String::from("            reasoningEfforts:\n              'off': null\n");
    for l in levels.iter().filter(|l| *l != "none") {
        out.push_str(&format!("              {}: {}\n", l, l));
    }
    out
}

/// DSH 모델 엔트리 한 건(줄 묶음, 끝 줄바꿈 없음).
fn dsh_model_entry(model: &str, levels: &[String]) -> String {
    let mut e = format!("          - id: {}\n            name: {} (vibe-proxy)", model, model);
    if !levels.is_empty() {
        e.push('\n');
        e.push_str(dsh_reasoning_efforts(levels).trim_end_matches('\n'));
        e.push_str("\n            compat:\n              supportsReasoningEffort: true\n              maxTokensField: max_tokens");
    }
    e
}

/// DSH vibe-proxy 블록 전체: 헤더 + 모델 엔트리들(누적 순서 그대로).
fn dsh_block(base_url: &str, entries: &[String]) -> String {
    let mut b = format!(
        "      vibe-proxy:\n        displayName: vibe-proxy (Mistral Vibe)\n        api: openai-completions\n        baseURL: {}\n        retryPolicy:\n          mode: normal\n          maxRetries: 3\n        models:\n",
        base_url
    );
    for e in entries {
        b.push_str(e);
        b.push('\n');
    }
    b
}

/// DSH 패치의 vibe-proxy 블록에서 이미 등록된 모델 엔트리(줄 묶음)들을 꺼낸다.
fn dsh_existing_models(text: &str) -> Vec<String> {
    let lines: Vec<&str> = text.lines().collect();
    let Some(vstart) = lines.iter().position(|l| *l == "      vibe-proxy:") else {
        return Vec::new();
    };
    let bend = (vstart + 1..lines.len())
        .find(|&i| !lines[i].trim().is_empty() && yaml_indent(lines[i]) <= 6)
        .unwrap_or(lines.len());
    let Some(mstart) = (vstart..bend).find(|&i| lines[i] == "        models:") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut i = mstart + 1;
    while i < bend {
        if lines[i].starts_with("          - id:") {
            let mut chunk: Vec<&str> = vec![lines[i]];
            i += 1;
            while i < bend && !lines[i].starts_with("          - id:") {
                chunk.push(lines[i]);
                i += 1;
            }
            while chunk.last().map(|l| l.trim().is_empty()).unwrap_or(false) {
                chunk.pop();
            }
            out.push(chunk.join("\n"));
        } else {
            i += 1;
        }
    }
    out
}

/// 에이전트에 모델(과 reasoning level)을 세팅한다. 쓴 파일 목록을 돌려준다.
fn apply_agent(home: &Path, id: &str, s: &Setup) -> std::io::Result<Vec<Written>> {
    let (model, base, key, level) = (s.model.id.as_str(), s.base, s.key, s.level);
    let levels = &s.model.reasoning;
    let vision = s.model.vision;
    let need_key = |agent: &str| -> std::io::Result<&str> {
        key.ok_or_else(|| {
            invalid(format!(
                "{} needs an API key in its config — run `vibe-proxy login` first",
                agent
            ))
        })
    };
    match id {
        "claude" => {
            let k = need_key("Claude Code")?;
            let mut obj = read_json_object(&claude_settings(home))?;
            obj.insert("model".into(), json!(model));
            let env = object_mut(&mut obj, "env");
            // Claude Code 의 /model 피커는 opus·sonnet·haiku 별칭이다. 각 별칭이
            // 어떤 모델로 풀리는지 ANTHROPIC_DEFAULT_*_MODEL 이 정하니, 적용한 모델을
            // 슬롯에 누적해 피커에서 고를 수 있게 한다(최신 → opus, 그다음 → sonnet…).
            let slots = [
                "ANTHROPIC_MODEL",
                "ANTHROPIC_DEFAULT_OPUS_MODEL",
                "ANTHROPIC_DEFAULT_SONNET_MODEL",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL",
            ];
            let ours = env
                .get("ANTHROPIC_BASE_URL")
                .and_then(Value::as_str)
                .map(|u| u.trim_end_matches('/').ends_with("/claude"))
                .unwrap_or(false);
            let mut acc: Vec<String> = Vec::new();
            if ours {
                for s in slots {
                    if let Some(m) = env.get(s).and_then(Value::as_str) {
                        if !m.is_empty() && !acc.iter().any(|x| x == m) {
                            acc.push(m.to_string());
                        }
                    }
                }
            }
            acc.retain(|m| m != model);
            acc.push(model.to_string());
            let pick = |from_end: usize| {
                acc.len()
                    .checked_sub(1 + from_end)
                    .and_then(|i| acc.get(i).cloned())
                    .unwrap_or_else(|| model.to_string())
            };
            env.insert("ANTHROPIC_BASE_URL".into(), json!(agent_base(id, base)));
            env.insert("ANTHROPIC_MODEL".into(), json!(pick(0)));
            // AUTH_TOKEN 이 남아 있으면 AUTH_TOKEN 이 우선이라 바꿔치운다
            env.insert("ANTHROPIC_API_KEY".into(), json!(k));
            env.insert("ANTHROPIC_AUTH_TOKEN".into(), json!(k));
            let display = |id: &str| {
                let name = cached_model(id)
                    .map(|c| c.name)
                    .filter(|n| !n.is_empty())
                    .unwrap_or_else(|| id.to_string());
                format!("{} (vibe-proxy)", name)
            };
            for (slot, from_end) in [
                ("ANTHROPIC_DEFAULT_OPUS_MODEL", 0),
                ("ANTHROPIC_DEFAULT_SONNET_MODEL", 1),
                ("ANTHROPIC_DEFAULT_HAIKU_MODEL", 2),
            ] {
                let m = pick(from_end);
                env.insert(slot.to_string(), json!(m.clone()));
                env.insert(format!("{}_NAME", slot), json!(display(&m)));
            }
            // Claude Code 는 effort 를 보낼 수 없다 — /claude 라우트가 캐시의 기본값을 넣는다
            set_model_effort(model, level);
            Ok(vec![write_json_backup(&claude_settings(home), &obj)?])
        }
        "codex" => {
            // 키는 env_key 없이 — 인증 헤더가 없으면 프록시가 저장된 키를 넣는다
            let text = read_trimmed(&codex_config(home));
            let text = toml_set_top(&text, "model", &format!("\"{}\"", model));
            let text = toml_set_top(&text, "model_provider", "\"vibe-proxy\"");
            let text = match level {
                Some(l) => toml_set_top(&text, "model_reasoning_effort", &format!("\"{}\"", l)),
                None => text,
            };
            let table = format!(
                "name = \"vibe-proxy (Mistral Vibe)\"\nbase_url = \"{}\"\nwire_api = \"responses\"\n",
                agent_base(id, base)
            );
            let text = toml_set_table(&text, "model_providers.vibe-proxy", &table);
            // 모델 카탈로그: /model 피커에 vibe-proxy 모델이 뜨게 한다(누적 —
            // codex debug models 의 번들 항목과 함께 저장). 번들 소스가 없으면 건너뛴다.
            let mut written = Vec::new();
            let cat = codex_catalog_path(home);
            if let Some(catalog) = codex_merge_catalog(&cat, codex_bundled_catalog().as_ref(), s.model) {
                let text = toml_set_top(&text, "model_catalog_json", &format!("\"{}\"", cat.display()));
                written.push(write_text_backup(&cat, &serde_json::to_string_pretty(&catalog).unwrap_or_default())?);
                written.push(write_text_backup(&codex_config(home), &text)?);
            } else {
                written.push(write_text_backup(&codex_config(home), &text)?);
            }
            Ok(written)
        }
        "opencode" => {
            let path = opencode_config(home);
            // 파일이 없거나 비었으면 빈 객체에서 시작한다
            let text = match read_trimmed(&path) {
                t if t.trim().is_empty() => "{\n}\n".to_string(),
                t => t,
            };
            // 이미 적혀 있는 provider.vibe-proxy 를 읽는다 — 모델 목록은 통째로 새로 쓰지
            // 않고 누적한다(에이전트 내부 모델 피커에서 여러 모델을 고를 수 있게).
            let mut provider = jsonc_get_object(&text, &["provider", "vibe-proxy"])
                .unwrap_or_else(|| {
                    json!({
                        "npm": "@ai-sdk/openai-compatible",
                        "name": "vibe-proxy (Mistral Vibe)",
                    })
                    .as_object()
                    .unwrap()
                    .clone()
                });
            provider["npm"] = json!("@ai-sdk/openai-compatible");
            provider["name"] = json!("vibe-proxy (Mistral Vibe)");
            let options = object_mut(&mut provider, "options");
            options.insert("baseURL".into(), json!(agent_base(id, base)));
            if let Some(k) = key {
                options.insert("apiKey".into(), json!(k));
            }
            let models = object_mut(&mut provider, "models");
            // OpenCode 모델 항목은 additionalProperties: false — 스키마의 키만 쓴다.
            // reasoning 은 bool, 선택지는 variants(피커에 provider/model:variant 로 뜬다).
            let entry = models.entry(model.to_string()).or_insert_with(|| json!({ "name": format!("{} (vibe-proxy)", model) }));
            if let Some(c) = s.model.context {
                entry["limit"] = json!({ "context": c });
            }
            entry["modalities"] = json!({ "input": if vision { vec!["text", "image"] } else { vec!["text"] }, "output": ["text"] });
            if !levels.is_empty() {
                entry["reasoning"] = json!(true);
                let variants: Map<String, Value> = levels.iter().map(|l| (l.clone(), json!({ "reasoningEffort": l }))).collect();
                entry["variants"] = Value::Object(variants);
            }
            entry.as_object_mut().unwrap().remove("options"); // 기본 effort 는 프록시가 넣는다
            let entry = serde_json::to_string_pretty(&provider).map_err(|e| invalid(format!("{}", e)))?;
            // 들여쓰기 4 로 다시 맞춘다(루트의 provider 객체 안)
            let entry = entry.lines().enumerate().map(|(n, l)| if n == 0 { l.to_string() } else { format!("  {}", l) }).collect::<Vec<_>>().join("\n");
            let text = jsonc_set(&text, &["provider", "vibe-proxy"], &entry)
                .ok_or_else(|| invalid(format!("{} is not a JSON object — edit it by hand", path.display())))?;
            let text = jsonc_set(&text, &["model"], &format!("\"vibe-proxy/{}\"", model))
                .ok_or_else(|| invalid("could not set the default model".into()))?;
            Ok(vec![write_text_backup(&path, &text)?])
        }
        "pi" => {
            let k = need_key("pi")?; // 키가 없으면 pi 가 로그인하라고 멈춘다
            let mut models = read_json_object(&pi_models(home))?;
            let providers = object_mut(&mut models, "providers");
            // 기존 vibe-proxy provider 에 모델을 누적한다 — pi 의 /model 피커가 전부 보여준다
            let mut p = match providers.get("vibe-proxy") {
                Some(v) if v.is_object() => v.as_object().unwrap().clone(),
                _ => Map::new(),
            };
            p.insert("name".into(), json!("vibe-proxy (Mistral Vibe)"));
            p.insert("baseUrl".into(), json!(agent_base(id, base)));
            p.insert("api".into(), json!("openai-completions"));
            p.insert("apiKey".into(), json!(k));
            let mut entry = json!({
                "id": model,
                "name": format!("{} (vibe-proxy)", model),
                "input": if vision { vec!["text", "image"] } else { vec!["text"] },
            });
            if let Some(c) = s.model.context {
                entry["contextWindow"] = json!(c);
            }
            if !levels.is_empty() {
                entry["reasoning"] = json!(true);
                entry["thinkingLevelMap"] = pi_thinking_level_map(levels);
            }
            merge_by_id(array_mut(&mut p, "models"), model, entry);
            providers.insert("vibe-proxy".into(), Value::Object(p));
            let mut settings = read_json_object(&pi_settings(home))?;
            settings.insert("defaultProvider".into(), json!("vibe-proxy"));
            settings.insert("defaultModel".into(), json!(model));
            Ok(vec![
                write_json_backup(&pi_models(home), &models)?,
                write_json_backup(&pi_settings(home), &settings)?,
            ])
        }
        "goose" => {
            let k = need_key("Goose")?;
            let text = read_trimmed(&goose_config(home));
            let text = yaml_set_top(&text, "GOOSE_PROVIDER", "openai");
            let text = yaml_set_top(&text, "GOOSE_MODEL", model);
            let text = yaml_set_nested(&text, "openai", "OPENAI_HOST", &agent_base(id, base), true);
            let text = yaml_set_nested(&text, "openai", "OPENAI_API_KEY", k, true);
            Ok(vec![write_text_backup(&goose_config(home), &text)?])
        }
        "hermes" => {
            let k = need_key("Hermes")?;
            let text = read_trimmed(&hermes_config(home));
            let text = yaml_set_nested(&text, "model", "default", model, true);
            let text = yaml_set_nested(&text, "model", "model", model, false); // 옛 키 이름
            let text = yaml_set_nested(&text, "model", "provider", "custom", true);
            let text = yaml_set_nested(&text, "model", "base_url", &agent_base(id, base), true);
            let text = yaml_set_nested(&text, "model", "api_key", k, true);
            Ok(vec![write_text_backup(&hermes_config(home), &text)?])
        }
        "openclaw" => {
            let mut obj = read_json_object(&openclaw_config(home))?;
            let providers = object_mut(object_mut(&mut obj, "models"), "providers");
            // 기존 vibe-proxy provider 에 모델을 누적한다(피커·허용 목록에 전부 남는다)
            let mut p = match providers.get("vibe-proxy") {
                Some(v) if v.is_object() => v.as_object().unwrap().clone(),
                _ => Map::new(),
            };
            p.insert("baseUrl".into(), json!(agent_base(id, base)));
            p.insert("api".into(), json!("openai-completions"));
            if let Some(k) = key {
                p.insert("apiKey".into(), json!(k));
            }
            let mut entry = json!({ "id": model, "name": format!("{} (vibe-proxy)", model) });
            if !levels.is_empty() {
                entry["reasoning"] = json!(true);
            }
            merge_by_id(array_mut(&mut p, "models"), model, entry);
            providers.insert("vibe-proxy".into(), Value::Object(p));
            let defaults = object_mut(object_mut(&mut obj, "agents"), "defaults");
            let primary = format!("vibe-proxy/{}", model);
            object_mut(defaults, "model").insert("primary".into(), json!(primary.clone()));
            // models 허용 목록이 있으면 그곳에도 넣어야 쓸 수 있다(누적: 지우지 않는다)
            if let Some(Value::Object(allow)) = defaults.get_mut("models") {
                allow.insert(primary, json!({}));
            }
            Ok(vec![write_json_backup(&openclaw_config(home), &obj)?])
        }
        "dsh" => {
            let patches = dsh_patches(home);
            if patches.is_empty() {
                return Err(invalid("no DSH profile with an llm-pi-ai entry under ~/.dsh/profiles/*/cordis.patch.yml".into()));
            }
            let new_entry = dsh_model_entry(model, levels);
            let effort = level.map(|l| if l == "none" { "off" } else { l });
            let mut out = Vec::new();
            for p in patches {
                let text = read_trimmed(&p);
                // 블록에 이미 등록된 모델은 유지(같은 id 면 새 것으로 바꾼다) — 누적
                let mut entries = dsh_existing_models(&text);
                entries.retain(|e| !e.starts_with(&format!("          - id: {}\n", model)));
                entries.push(new_entry.clone());
                let block = dsh_block(&agent_base(id, base), &entries);
                let text = dsh_patch(&text, &block, model, effort).ok_or_else(|| invalid(format!("unexpected layout in {}", p.display())))?;
                out.push(write_text_backup(&p, &text)?);
            }
            Ok(out)
        }
        _ => Err(invalid(format!("unknown agent: {}", id))),
    }
}

/// 그 에이전트가 이미 vibe-proxy 를 쓰게 되어 있으면 모델 이름.
fn agent_status(home: &Path, id: &str, _base: &str) -> Option<String> {
    match id {
        "claude" => {
            let obj = read_json_object(&claude_settings(home)).ok()?;
            let env = obj.get("env")?.as_object()?;
            let u = env.get("ANTHROPIC_BASE_URL")?.as_str()?;
            if u.trim_end_matches('/').ends_with("/claude") {
                env.get("ANTHROPIC_MODEL").and_then(Value::as_str).map(str::to_string)
            } else {
                None
            }
        }
        "codex" => {
            let text = read_trimmed(&codex_config(home));
            (toml_get_top(&text, "model_provider").as_deref() == Some("vibe-proxy"))
                .then(|| toml_get_top(&text, "model"))
                .flatten()
        }
        "opencode" => jsonc_get_string(&read_trimmed(&opencode_config(home)), &["model"])
            .and_then(|m| m.strip_prefix("vibe-proxy/").map(str::to_string)),
        "pi" => {
            let s = read_json_object(&pi_settings(home)).ok()?;
            (s.get("defaultProvider").and_then(Value::as_str) == Some("vibe-proxy"))
                .then(|| s.get("defaultModel").and_then(Value::as_str).map(str::to_string))
                .flatten()
        }
        "goose" => {
            let t = read_trimmed(&goose_config(home));
            let host = yaml_get_nested(&t, "openai", "OPENAI_HOST")?;
            (yaml_get_top(&t, "GOOSE_PROVIDER").as_deref() == Some("openai")
                && host.trim_end_matches('/').ends_with("/openai"))
                .then(|| yaml_get_top(&t, "GOOSE_MODEL"))
                .flatten()
        }
        "hermes" => {
            let t = read_trimmed(&hermes_config(home));
            let u = yaml_get_nested(&t, "model", "base_url")?;
            u.contains("/openai/")
                .then(|| yaml_get_nested(&t, "model", "default").or_else(|| yaml_get_nested(&t, "model", "model")))
                .flatten()
        }
        "openclaw" => {
            let obj = read_json_object(&openclaw_config(home)).ok()?;
            obj.get("agents")?.get("defaults")?.get("model")?.get("primary")?.as_str()?.strip_prefix("vibe-proxy/").map(str::to_string)
        }
        "dsh" => dsh_patches(home).iter().find_map(|p| {
            let lines: Vec<String> = read_trimmed(p).lines().map(str::to_string).collect();
            let (s, e) = entry_span(&lines, "agent-default-model")?;
            ((s..e).any(|i| lines[i] == "    provider: vibe-proxy")).then(|| {
                (s..e).find(|&i| lines[i].starts_with("    model:")).map(|i| yaml_unquote(lines[i].split_once(':').unwrap().1))
            }).flatten()
        }),
        _ => None,
    }
}


// ---- 적용 기록·되돌리기 ------------------------------------------------------------------
//
// vibe-proxy provider 가 에이전트를 바꿀 때 "원래 무엇을 쓰고 있었나"를 키 단위로
// 적어 둔다(~/.config/vibe-proxy/agents.json). `vibe-proxy off`(또는 `provider restore`)는
// 그 키들만 원래 값으로 되돌리고, `vibe-proxy on`은 다시 적용한다. 파일 통째 복원이
// 아니라 키 단위라서, 그 사이 에이전트가 settings 에 다른 걸 추가해도 안전하다.
// 프로바이더 항목(OpenCode provider·pi models·Codex 테이블 등)은 남겨 둔다 — 해롭지
// 않고 `on` 이 즉시 복귀한다.

/// 에이전트 하나의 기록.
#[derive(Clone, Debug, Default, PartialEq)]
struct AgentRecord {
    model: String,
    level: Option<String>,
    base: String,
    /// 지금 적용돼 있나(off·restore 로 되돌리면 false)
    applied: bool,
    /// 처음 바꾸기 전의 선택 키 값. Null = 원래 없던 키. dsh 는 파일 경로 → {provider, model, reasoningEffort}.
    previous: Map<String, Value>,
}

fn agents_state_path() -> PathBuf {
    config_dir().join("agents.json")
}

fn load_agents_state() -> Map<String, Value> {
    serde_json::from_str::<Value>(&std::fs::read_to_string(agents_state_path()).unwrap_or_default())
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default()
}

fn save_agents_state(state: &Map<String, Value>) {
    let mut text = serde_json::to_string_pretty(state).unwrap_or_default();
    text.push('\n');
    // 원래 provider 의 토큰이 들어 있으므로 키 파일처럼 600 으로
    let _ = write_private(&agents_state_path(), text.as_bytes());
}

/// 0600 으로 만들어 쓴다(키·토큰이 들어가는 파일용).
fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        f.write_all(bytes)?;
        f.flush()?;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, bytes)?;
    }
    Ok(())
}

impl AgentRecord {
    fn to_json(&self) -> Value {
        json!({ "model": self.model, "level": self.level, "base": self.base, "applied": self.applied, "previous": Value::Object(self.previous.clone()) })
    }

    fn from_json(v: &Value) -> Option<AgentRecord> {
        Some(AgentRecord {
            model: vstr(v, "model")?.to_string(),
            level: vstr(v, "level").map(str::to_string),
            base: vstr(v, "base").unwrap_or("").to_string(),
            applied: v.get("applied").and_then(Value::as_bool).unwrap_or(true),
            previous: v.get("previous").and_then(Value::as_object).cloned().unwrap_or_default(),
        })
    }
}

fn record_in(state: &Map<String, Value>, id: &str) -> Option<AgentRecord> {
    state.get(id).and_then(AgentRecord::from_json)
}

/// 되돌릴 "지금 뭘 쓰는가" 키(dsh 제외 — 프로파일마다 하나).
fn selection_keys(id: &str) -> &'static [&'static str] {
    match id {
        "claude" => &[
            "model",
            "env.ANTHROPIC_BASE_URL",
            "env.ANTHROPIC_API_KEY",
            "env.ANTHROPIC_AUTH_TOKEN",
            "env.ANTHROPIC_MODEL",
            "env.ANTHROPIC_DEFAULT_OPUS_MODEL",
            "env.ANTHROPIC_DEFAULT_SONNET_MODEL",
            "env.ANTHROPIC_DEFAULT_HAIKU_MODEL",
            "env.ANTHROPIC_DEFAULT_OPUS_MODEL_NAME",
            "env.ANTHROPIC_DEFAULT_SONNET_MODEL_NAME",
            "env.ANTHROPIC_DEFAULT_HAIKU_MODEL_NAME",
        ],
        "codex" => &["model", "model_provider", "model_reasoning_effort", "model_catalog_json"],
        "opencode" => &["model"],
        "pi" => &["defaultProvider", "defaultModel"],
        "goose" => &["GOOSE_PROVIDER", "GOOSE_MODEL"],
        "hermes" => &["model.default", "model.provider", "model.base_url", "model.api_key"],
        "openclaw" => &["agents.defaults.model.primary"],
        _ => &[],
    }
}

// ---- JSON 점 표기 경로 --------------------------------------------------------------------

fn json_get_path<'a>(obj: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    let mut cur: &Value = obj.get(path.split('.').next()?)?;
    for seg in path.split('.').skip(1) {
        cur = cur.get(seg)?;
    }
    Some(cur)
}

fn json_set_path(obj: &mut Map<String, Value>, path: &str, v: Value) {
    let mut segs = path.split('.');
    let first = segs.next().unwrap_or("").to_string();
    if segs.next().is_none() {
        obj.insert(first, v);
        return;
    }
    let rest: Vec<&str> = path.split('.').skip(1).collect();
    let node = obj.entry(first).or_insert_with(|| Value::Object(Map::new()));
    if !node.is_object() {
        *node = Value::Object(Map::new());
    }
    let mut cur = node.as_object_mut().unwrap();
    for (i, seg) in rest.iter().enumerate() {
        if i + 1 == rest.len() {
            cur.insert(seg.to_string(), v);
            return;
        }
        let node = cur.entry(seg.to_string()).or_insert_with(|| Value::Object(Map::new()));
        if !node.is_object() {
            *node = Value::Object(Map::new());
        }
        cur = node.as_object_mut().unwrap();
    }
}

fn json_remove_path(obj: &mut Map<String, Value>, path: &str) -> Option<Value> {
    let mut segs = path.split('.');
    let first = segs.next()?.to_string();
    if segs.next().is_none() {
        return obj.remove(&first);
    }
    let rest: Vec<&str> = path.split('.').skip(1).collect();
    let node = obj.get_mut(&first)?.as_object_mut()?;
    let mut cur = node;
    for (i, seg) in rest.iter().enumerate() {
        if i + 1 == rest.len() {
            return cur.remove(*seg);
        }
        cur = cur.get_mut(*seg)?.as_object_mut()?;
    }
    None
}

/// DSH agent-default-model 엔트리의 현재 provider/model/reasoningEffort.
fn dsh_default_model(lines: &[String]) -> Option<Map<String, Value>> {
    let (s, e) = entry_span(lines, "agent-default-model")?;
    let get = |k: &str| (s..e).find(|&i| lines[i].starts_with(&format!("    {}:", k))).map(|i| yaml_unquote(lines[i].split_once(':').unwrap().1));
    let mut m = Map::new();
    m.insert("provider".into(), get("provider").map(Value::String).unwrap_or(Value::Null));
    m.insert("model".into(), get("model").map(Value::String).unwrap_or(Value::Null));
    m.insert("reasoningEffort".into(), get("reasoningEffort").map(Value::String).unwrap_or(Value::Null));
    Some(m)
}

/// agent-default-model 의 provider/model/reasoningEffort 를 주어진 값으로(None 이면 그 줄 제거).
fn dsh_set_default(text: &str, provider: Option<&str>, model: Option<&str>, effort: Option<&str>) -> Option<String> {
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    let (s, mut e) = entry_span(&lines, "agent-default-model")?;
    for (k, v) in [("provider", provider), ("model", model), ("reasoningEffort", effort)] {
        match (s..e).find(|i| lines[*i].starts_with(&format!("    {}:", k))) {
            Some(i) => match v {
                Some(v) => lines[i] = format!("    {}: {}", k, v),
                None => {
                    lines.remove(i);
                    e -= 1;
                }
            },
            None => {
                if let Some(v) = v {
                    let cfg = (s..e).find(|&i| lines[i] == "  config:")?;
                    lines.insert(cfg + 1, format!("    {}: {}", k, v));
                    e += 1;
                }
            }
        }
    }
    Some(join_lines(&lines))
}

/// 파일 하나에서 에이전트의 선택 키 값을 읽어 out 에 채운다(파일은 에이전트별 고정).
fn selection_from(id: &str, file: &Path, content: &str, out: &mut Map<String, Value>) {
    let name = file.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_default();
    match id {
        "claude" | "openclaw" | "pi" => {
            if id == "pi" && name != "settings.json" {
                return;
            }
            // 파일이 없거나 깨졌으면 모든 키를 "원래 없음"으로 — restore 때 지우게 한다
            let parsed = serde_json::from_str::<Value>(content).ok().and_then(|v| v.as_object().cloned());
            for k in selection_keys(id) {
                let v = parsed.as_ref().and_then(|obj| json_get_path(obj, k)).cloned().unwrap_or(Value::Null);
                out.insert(k.to_string(), v);
            }
        }
        "codex" => {
            for k in selection_keys(id) {
                out.insert(k.to_string(), toml_get_top(content, k).map(Value::String).unwrap_or(Value::Null));
            }
        }
        "opencode" => {
            for k in selection_keys(id) {
                out.insert(k.to_string(), jsonc_get_string(content, &[k]).map(Value::String).unwrap_or(Value::Null));
            }
        }
        "goose" => {
            for k in selection_keys(id) {
                out.insert(k.to_string(), yaml_get_top(content, k).map(Value::String).unwrap_or(Value::Null));
            }
        }
        "hermes" => {
            for k in selection_keys(id) {
                let (_, sub) = k.split_once('.').unwrap();
                out.insert(k.to_string(), yaml_get_nested(content, "model", sub).map(Value::String).unwrap_or(Value::Null));
            }
        }
        "dsh" => {
            let lines: Vec<String> = content.lines().map(str::to_string).collect();
            if let Some(m) = dsh_default_model(&lines) {
                out.insert(file.display().to_string(), Value::Object(m));
            }
        }
        _ => {}
    }
}

/// 그 선택 값들이 이미 vibe-proxy 를 가리키고 있나(기록 없이 적용된 옛 상태).
fn selection_is_ours(id: &str, out: &Map<String, Value>) -> bool {
    let s = |k: &str| vstr(out.get(k).unwrap_or(&Value::Null), "x").map(str::to_string).or_else(|| out.get(k).and_then(Value::as_str).map(str::to_string));
    match id {
        "claude" => s("env.ANTHROPIC_BASE_URL").map(|u| u.trim_end_matches('/').ends_with("/claude")).unwrap_or(false),
        "codex" => s("model_provider").as_deref() == Some("vibe-proxy"),
        "opencode" => s("model").map(|m| m.starts_with("vibe-proxy/")).unwrap_or(false),
        "pi" => s("defaultProvider").as_deref() == Some("vibe-proxy"),
        "goose" => s("GOOSE_PROVIDER").as_deref() == Some("openai"),
        "hermes" => s("model.base_url").map(|u| u.contains("/openai/v1")).unwrap_or(false),
        "openclaw" => s("agents.defaults.model.primary").map(|m| m.starts_with("vibe-proxy/")).unwrap_or(false),
        "dsh" => out.values().next().and_then(|v| vstr(v, "provider")) == Some("vibe-proxy"),
        _ => false,
    }
}

/// 파일의 가장 오래된 vibe-proxy 백업(타임스탬프 문자열이라 사전순 = 시간순).
fn oldest_backup(path: &Path) -> Option<PathBuf> {
    let dir = path.parent()?;
    let prefix = format!("{}.bak-vibe-proxy-", path.file_name()?.to_string_lossy());
    let mut found: Vec<PathBuf> = std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.file_name().map(|n| n.to_string_lossy().starts_with(&prefix)).unwrap_or(false))
        .collect();
    found.sort();
    found.into_iter().next()
}

/// 바꾸기 전의 선택 키 값들을 모은다. 이미 vibe-proxy 를 가리키고 있으면(기록 없이
/// 적용된 옛 상태) 가장 오래된 백업 파일에서 원래 값을 찾는다.
fn capture_previous(home: &Path, id: &str) -> Map<String, Value> {
    let files = agent_config_files(home, id);
    let mut out = Map::new();
    for f in &files {
        selection_from(id, f, &read_trimmed(f), &mut out);
    }
    if !selection_is_ours(id, &out) {
        return out;
    }
    let mut old = Map::new();
    for f in &files {
        if let Some(b) = oldest_backup(f) {
            selection_from(id, f, &read_trimmed(&b), &mut old);
        }
    }
    if !old.is_empty() && !selection_is_ours(id, &old) {
        old
    } else {
        out
    }
}

/// 선택 키들을 기록된 원래 값으로 되돌린다. 기록이 없으면 아무것도 안 한다.
fn restore_agent(home: &Path, id: &str, previous: &Map<String, Value>) -> std::io::Result<Vec<Written>> {
    let str_of = |v: &Value| if v.is_null() { None } else { v.as_str().map(str::to_string) };
    let mut out = Vec::new();
    match id {
        "claude" => {
            let mut obj = read_json_object(&claude_settings(home))?;
            for (k, v) in previous {
                match str_of(v) {
                    Some(s) => json_set_path(&mut obj, k, Value::String(s)),
                    None => {
                        json_remove_path(&mut obj, k);
                    }
                }
            }
            out.push(write_json_backup(&claude_settings(home), &obj)?);
        }
        "pi" => {
            let mut obj = read_json_object(&pi_settings(home))?;
            for (k, v) in previous {
                match str_of(v) {
                    Some(s) => {
                        obj.insert(k.clone(), Value::String(s));
                    }
                    None => {
                        obj.remove(k);
                    }
                }
            }
            out.push(write_json_backup(&pi_settings(home), &obj)?);
        }
        "openclaw" => {
            let mut obj = read_json_object(&openclaw_config(home))?;
            for (k, v) in previous {
                match str_of(v) {
                    Some(s) => json_set_path(&mut obj, k, Value::String(s)),
                    None => {
                        json_remove_path(&mut obj, k);
                    }
                }
            }
            out.push(write_json_backup(&openclaw_config(home), &obj)?);
        }
        "codex" => {
            let mut text = read_trimmed(&codex_config(home));
            for (k, v) in previous {
                text = match str_of(v) {
                    Some(s) => toml_set_top(&text, k, &format!("\"{}\"", s)),
                    None => toml_remove_top(&text, k),
                };
            }
            out.push(write_text_backup(&codex_config(home), &text)?);
        }
        "opencode" => {
            let path = opencode_config(home);
            let mut text = read_trimmed(&path);
            for (k, v) in previous {
                text = match str_of(v) {
                    Some(s) => jsonc_set(&text, &[k], &format!("\"{}\"", s)).ok_or_else(|| invalid(format!("{} is not a JSON object", path.display())))?,
                    None => jsonc_remove(&text, &[k]).unwrap_or(text),
                };
            }
            out.push(write_text_backup(&path, &text)?);
        }
        "goose" => {
            let mut text = read_trimmed(&goose_config(home));
            for (k, v) in previous {
                text = match str_of(v) {
                    Some(s) => yaml_set_top(&text, k, &s),
                    None => yaml_remove_top(&text, k),
                };
            }
            out.push(write_text_backup(&goose_config(home), &text)?);
        }
        "hermes" => {
            let mut text = read_trimmed(&hermes_config(home));
            for (k, v) in previous {
                let (_, sub) = k.split_once('.').unwrap();
                text = match str_of(v) {
                    Some(s) => yaml_set_nested(&text, "model", sub, &s, true),
                    None => yaml_remove_nested(&text, "model", sub),
                };
            }
            out.push(write_text_backup(&hermes_config(home), &text)?);
        }
        "dsh" => {
            for (path, v) in previous {
                let p = PathBuf::from(path);
                if !p.exists() {
                    continue;
                }
                let text = read_trimmed(&p);
                let get = |k: &str| v.get(k).and_then(Value::as_str);
                let text = dsh_set_default(&text, get("provider"), get("model"), get("reasoningEffort"))
                    .ok_or_else(|| invalid(format!("unexpected layout in {}", p.display())))?;
                out.push(write_text_backup(&p, &text)?);
            }
        }
        _ => {}
    }
    Ok(out)
}

/// 적용하고 기록을 갱신한다. 처음 바꾸는 에이전트만 previous 를 capture 한다 — 이미 기록이
/// 있으면(꺼 둔 상태 포함) 원래 값을 절대 덮어쓰지 않는다.
fn apply_tracked(home: &Path, id: &str, s: &Setup) -> std::io::Result<Vec<Written>> {
    let mut state = load_agents_state();
    let existing = record_in(&state, id);
    let previous = match &existing {
        Some(r) if !r.previous.is_empty() => r.previous.clone(),
        _ => capture_previous(home, id),
    };
    let written = apply_agent(home, id, s)?;
    let rec = AgentRecord { model: s.model.id.clone(), level: s.level.map(str::to_string), base: s.base.to_string(), applied: true, previous };
    state.insert(id.to_string(), rec.to_json());
    save_agents_state(&state);
    Ok(written)
}

/// 기록된 에이전트를 원래대로. 서비스는 건드리지 않는다.
fn restore_tracked(home: &Path, id: &str) -> std::io::Result<AgentRecord> {
    let mut state = load_agents_state();
    let mut rec = record_in(&state, id).ok_or_else(|| invalid(format!("{} has no vibe-proxy record — nothing to restore", agent_name(id))))?;
    if rec.applied {
        restore_agent(home, id, &rec.previous)?;
    }
    rec.applied = false;
    state.insert(id.to_string(), rec.to_json());
    save_agents_state(&state);
    Ok(rec)
}

/// 기록된 에이전트 전부(또는 하나)를 되돌린다. 결과는 (id, 모델, Ok(쓴 파일 수)|Err).
fn restore_agents(home: &Path, only: Option<&str>) -> Vec<(String, String, std::io::Result<usize>)> {
    let state = load_agents_state();
    let ids: Vec<String> = match only {
        Some(id) => vec![id.to_string()],
        None => state.keys().cloned().collect(),
    };
    ids.into_iter()
        .filter_map(|id| record_in(&state, &id).map(|r| (id, r)))
        .map(|(id, r)| {
            let res = restore_tracked(home, &id).map(|x| x.previous.len());
            (id.clone(), r.model.clone(), res)
        })
        .collect()
}

/// 꺼 둔(applied=false) 에이전트를 다시 적용한다 — `vibe-proxy on` 용.
fn reapply_paused(home: &Path, base: &str, key: Option<&str>) -> Vec<(String, String, std::io::Result<usize>)> {
    let state = load_agents_state();
    let mut out = Vec::new();
    for (id, v) in &state {
        let Some(mut r) = AgentRecord::from_json(v) else { continue };
        if r.applied {
            continue;
        }
        let info = cached_model(&r.model).unwrap_or(ModelInfo { id: r.model.clone(), ..ModelInfo::default() });
        let setup = Setup { model: &info, level: r.level.as_deref(), base, key };
        let res = apply_tracked(home, id, &setup).map(|w| w.len());
        r.applied = res.is_ok();
        out.push((id.clone(), r.model.clone(), res));
    }
    out
}

/// `vibe-proxy state` 용 요약: "Claude Code → mistral-large-4-0 (applied) · OpenCode → … (paused)".
fn agents_summary(_home: &Path) -> Option<String> {
    let state = load_agents_state();
    if state.is_empty() {
        return None;
    }
    let parts: Vec<String> = state
        .iter()
        .filter_map(|(id, v)| AgentRecord::from_json(v).map(|r| format!("{} → {}{}", agent_name(id), r.model, if r.applied { "" } else { " (paused)" })))
        .collect();
    Some(parts.join(" · "))
}
fn tilde(p: &Path, home: &Path) -> String {
    match p.strip_prefix(home) {
        Ok(r) => format!("~/{}", r.display()),
        Err(_) => p.display().to_string(),
    }
}

// ---- 모델 목록 ---------------------------------------------------------------------

/// 대화 모델이 아닌 것(임베딩·전사·음성·OCR)은 목록에서 뺀다.
fn is_non_chat_model(id: &str) -> bool {
    let l = id.to_ascii_lowercase();
    ["embed", "transcribe", "moderation", "voxtral", "whisper", "audio", "tts", "ocr", "-asr"]
        .iter()
        .any(|k| l.contains(k))
}

/// 패밀리 우선순위(large → medium → small → magistral → codestral → glm → 나머지).
fn model_rank(id: &str) -> u8 {
    let l = id.to_ascii_lowercase();
    if l.starts_with("mistral-large") {
        0
    } else if l.starts_with("mistral-medium") {
        1
    } else if l.starts_with("mistral-small") {
        2
    } else if l.starts_with("magistral") {
        3
    } else if l.starts_with("codestral") {
        4
    } else if l.contains("glm") {
        5
    } else {
        6
    }
}

/// 모델 목록(메타데이터 + reasoning effort 캐시): 로컬 프록시 → 실패 시 저장된 키로 업스트림 직접.
fn fetch_models(base: &str, key: Option<&str>) -> Result<Vec<ModelInfo>, String> {
    ensure_model_cache(base, key, false, &mut |_| {})
}

// ---- 모델 캐시: 메타데이터 + 모델별 reasoning effort 집합 ------------------------------

/// Mistral 의 reasoning_effort 정규 순서(낮은 것부터).
const EFFORT_ORDER: &[&str] = &["none", "minimal", "low", "medium", "high", "xhigh", "max"];

/// 모델 하나: /v1/models 메타데이터 + 프로브로 알아낸 effort 집합.
#[derive(Clone, Debug, Default, PartialEq)]
struct ModelInfo {
    id: String,
    name: String,
    context: Option<u64>,
    vision: bool,
    /// 지원하는 reasoning_effort(정규 순서). 추론 없는 모델은 빈 벡터.
    reasoning: Vec<String>,
    /// 프로브 완료 여부(빈 벡터가 "아직 안 해봄"인지 "없음"인지 구분)
    probed: bool,
    /// 사용자가 고른 기본 effort — /claude·/codex 라우트가 요청에 넣는다.
    effort: Option<String>,
}

impl ModelInfo {
    fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "context": self.context,
            "vision": self.vision,
            "reasoning": self.reasoning,
            "probed": self.probed,
            "effort": self.effort,
        })
    }

    fn from_json(id: &str, v: &Value) -> ModelInfo {
        ModelInfo {
            id: id.to_string(),
            name: vstr(v, "name").unwrap_or(id).to_string(),
            context: v.get("context").and_then(Value::as_u64),
            vision: v.get("vision").and_then(Value::as_bool).unwrap_or(false),
            reasoning: v.get("reasoning").and_then(Value::as_array).map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect()).unwrap_or_default(),
            probed: v.get("probed").and_then(Value::as_bool).unwrap_or(false),
            effort: vstr(v, "effort").map(str::to_string),
        }
    }
}

fn model_cache_path() -> PathBuf {
    config_dir().join("models.json")
}

/// (fetched_at, 모델별 정보) — 파일이 없거나 깨졌으면 None.
fn load_model_cache() -> Option<(u64, std::collections::BTreeMap<String, ModelInfo>)> {
    let v: Value = serde_json::from_str(&std::fs::read_to_string(model_cache_path()).ok()?).ok()?;
    let fetched_at = v.get("fetched_at").and_then(Value::as_u64)?;
    let mut out = std::collections::BTreeMap::new();
    if let Some(Value::Object(m)) = v.get("models") {
        for (id, info) in m {
            out.insert(id.clone(), ModelInfo::from_json(id, info));
        }
    }
    Some((fetched_at, out))
}

fn save_model_cache(fetched_at: u64, models: &std::collections::BTreeMap<String, ModelInfo>) -> std::io::Result<()> {
    let obj: Map<String, Value> = models.iter().map(|(id, m)| (id.clone(), m.to_json())).collect();
    let text = serde_json::to_string_pretty(&json!({ "fetched_at": fetched_at, "models": Value::Object(obj) })).unwrap_or_default();
    if let Some(parent) = model_cache_path().parent() {
        std::fs::create_dir_all(parent)?;
    }
    write_private(&model_cache_path(), text.as_bytes())
}

/// /v1/models 본문 → ModelInfo 목록(effort 는 아직 비어 있음). completion_chatfalse
/// 인 모델(임베딩·음성·OCR)은 이름과 무관하게 뺀다.
fn parse_model_info(body: &[u8]) -> Vec<ModelInfo> {
    let v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Vec::new(),
    };
    let mut out: Vec<ModelInfo> = v
        .get("data")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter(|m| m.get("capabilities").and_then(|c| c.get("completion_chat")).and_then(Value::as_bool) != Some(false))
                .filter(|m| vstr(m, "id").map(|id| !is_non_chat_model(id)).unwrap_or(false))
                .map(|m| ModelInfo {
                    id: vstr(m, "id").unwrap_or("").to_string(),
                    name: vstr(m, "name").unwrap_or("").to_string(),
                    context: m.get("max_context_length").and_then(Value::as_u64),
                    vision: m.get("capabilities").and_then(|c| c.get("vision")).and_then(Value::as_bool).unwrap_or(false),
                    reasoning: Vec::new(),
                    probed: false,
                    effort: None,
                })
                .collect()
        })
        .unwrap_or_default();
    out.sort_by(|a, b| model_rank(&a.id).cmp(&model_rank(&b.id)).then_with(|| a.id.cmp(&b.id)));
    out.dedup_by(|a, b| a.id == b.id);
    out
}

fn now_secs() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// 400 메시지에서 지원 effort 집합을 꺼낸다. 두 가지 형식이 있다:
/// `[<ReasoningEffort.high: 'high'>, …]`, `(…'none'…)`, `['low', 'high', 'max']`.
/// `requested` 는 이번 프로브가 보낸 값 — 400 메시지에 그 값도 같이 나오므로 뺀다
/// (xhigh 를 물었을 때만 xhigh 를 빼고, max 를 물었을 때는 xhigh 도 지원 값이다).
fn parse_efforts(text: &str, requested: &str) -> Vec<String> {
    EFFORT_ORDER
        .iter()
        .filter(|l| **l != requested && text.contains(&format!("'{}'", l)))
        .map(|l| l.to_string())
        .collect()
}

/// 첫 번째 프로브(xhigh) 응답 해석: 400/422 이면 지원 집합을 파싱하고,
/// reasoning/effort 관련 거절이면 빈 벡터("추론 없음")로 인정한다. 그 외 상태는 실패(None).
fn classify_first_probe(status: u16, text: &str) -> Option<Vec<String>> {
    if !matches!(status, 400 | 422) {
        return None;
    }
    let parsed = parse_efforts(text, "xhigh");
    if !parsed.is_empty() {
        return Some(parsed);
    }
    let lower = text.to_ascii_lowercase();
    if lower.contains("reasoning") || lower.contains("effort") {
        Some(Vec::new())
    } else {
        None
    }
}

/// 두 번째 프로브(max) 응답 해석: xhigh 가 이미 200 이었으므로 400/422 파싱이 비어도 ["xhigh"] 유지.
fn classify_second_probe(status: u16, text: &str) -> Option<Vec<String>> {
    if status == 200 {
        return Some(EFFORT_ORDER.iter().map(|s| s.to_string()).collect());
    }
    if !matches!(status, 400 | 422) {
        return None;
    }
    let parsed = parse_efforts(text, "max");
    if parsed.is_empty() {
        Some(vec!["xhigh".to_string()])
    } else {
        Some(parsed)
    }
}

/// 모델 하나를 프로브: 지원하지 않을 가능성이 높은 xhigh 를 보내면 검증 단계(400)에서
/// 지원 집합을 알려준다 — 추론 전이라 토큰이 들지 않는다. 200 이면 xhigh 지원.
/// 추론이 없는 모델은 "not enabled" 메시지 → 빈 벡터. 통신·인증·서버 오류는 None —
/// "추론 없음"과 구분해야 프로브 실패가 effort 제거로 이어지지 않는다.
fn probe_reasoning(base: &str, key: Option<&str>, model: &str) -> Option<Vec<String>> {
    let path = "/v1/chat/completions";
    let send_probe = |effort: &str| -> Option<(u16, Vec<u8>)> {
        let body = serde_json::to_vec(&json!({
            "model": model,
            "reasoning_effort": effort,
            "max_tokens": 1,
            "messages": [{"role": "user", "content": "hi"}],
        }))
        .ok()?;
        let local_url = format!("{}{}", base.trim_end_matches('/'), path);
        match http_request_headers("POST", &local_url, Some(&body), None, &[("X-Vibe-Proxy-Probe", "1")]) {
            Ok(r) => Some(r),
            Err(_) => {
                let k = key?;
                let upstream = std::env::var("VIBE_PROXY_UPSTREAM").unwrap_or_else(|_| "https://api.mistral.ai".into());
                let up_url = format!("{}{}", upstream.trim_end_matches('/'), path);
                http_request_headers("POST", &up_url, Some(&body), Some(k), &[]).ok()
            }
        }
    };
    let (status, resp) = send_probe("xhigh")?;
    if status != 200 {
        return classify_first_probe(status, &String::from_utf8_lossy(&resp));
    }
    // xhigh 를 받는 모델: 최상단 max 까지 받으면 전부 지원으로 보고, 아니면 그 400 에서 집합을 읽는다
    let (status2, resp2) = send_probe("max")?;
    classify_second_probe(status2, &String::from_utf8_lossy(&resp2))
}

/// 아직 프로브하지 않은(또는 오래된) 모델을 8개씩 병렬로 프로브한다.
/// 통신이 실패한 모델은 probed=false 로 남겨 다음 refresh 에서 다시 시도한다.
fn probe_models(base: &str, key: Option<&str>, models: &mut [ModelInfo]) {
    for chunk in models.chunks_mut(8) {
        let ids: Vec<String> = chunk.iter().map(|m| m.id.clone()).collect();
        let results: Vec<Option<Vec<String>>> = std::thread::scope(|scope| {
            let handles: Vec<_> = ids.iter().map(|id| scope.spawn(|| probe_reasoning(base, key, id))).collect();
            handles.into_iter().map(|h| h.join().ok().flatten()).collect()
        });
        for (m, r) in chunk.iter_mut().zip(results) {
            if let Some(levels) = r {
                m.reasoning = levels;
                m.probed = true;
            }
        }
    }
}

const MODEL_CACHE_TTL: u64 = 7 * 86400;

/// 모델 목록 + 캐시: /v1/models 메타데이터와 합치고, 새 모델이거나 7일 지났으면 프로브.
/// refresh 면 무조건 다시 프로브.
fn ensure_model_cache(base: &str, key: Option<&str>, refresh: bool, on_probe: &mut dyn FnMut(usize)) -> Result<Vec<ModelInfo>, String> {
    let body = match http_get_auth(&format!("{}/v1/models", base.trim_end_matches('/')), None) {
        Ok((200, b)) => b,
        Ok((status, _)) => return Err(format!("local proxy answered HTTP {} for /v1/models", status)),
        Err(_) => match key {
            Some(k) => {
                let upstream = std::env::var("VIBE_PROXY_UPSTREAM").unwrap_or_else(|_| "https://api.mistral.ai".into());
                match http_get_auth(&format!("{}/v1/models", upstream.trim_end_matches('/')), Some(k)) {
                    Ok((200, b)) => b,
                    Ok((status, _)) => return Err(format!("upstream answered HTTP {} for /v1/models", status)),
                    Err(e) => return Err(format!("vibe-proxy is not running and the upstream is unreachable: {}", e)),
                }
            }
            None => return Err("vibe-proxy is not running (vibe-proxy on) and there is no stored key (vibe-proxy login)".into()),
        },
    };
    let mut models = parse_model_info(&body);
    if models.is_empty() {
        return Err("the model list is empty".into());
    }
    let cache = load_model_cache();
    let now = now_secs();
    let stale = refresh || cache.as_ref().map(|c| now.saturating_sub(c.0) > MODEL_CACHE_TTL).unwrap_or(true);
    let mut fresh: Vec<ModelInfo> = Vec::new();
    for m in &mut models {
        match cache.as_ref().and_then(|c| c.1.get(&m.id)) {
            Some(c) if !stale && c.probed => {
                m.reasoning = c.reasoning.clone();
                m.probed = true;
                m.effort = c.effort.clone();
            }
            _ => fresh.push(m.clone()),
        }
    }
    // 새 것만 프로브하고 다시 합친다
    if !fresh.is_empty() {
        on_probe(fresh.len());
        probe_models(base, key, &mut fresh);
    }
    let by_id: std::collections::BTreeMap<String, ModelInfo> = fresh.into_iter().map(|m| (m.id.clone(), m)).collect();
    for m in models.iter_mut() {
        if let Some(f) = by_id.get(&m.id) {
            if f.probed {
                m.reasoning = f.reasoning.clone();
                m.probed = true;
            } else if let Some(c) = cache.as_ref().and_then(|c| c.1.get(&m.id)) {
                // 프로브가 통신 실패로 끝났다 — 이전에 알던 집합을 유지한다(빈 집합으로 덮지 않는다)
                m.reasoning = c.reasoning.clone();
                m.probed = c.probed;
            }
        }
        // 다시 프로브한 모델이라도 사용자가 고른 기본 effort 는 남긴다(요청 시점에 클램프)
        if m.effort.is_none() {
            let previous = cache.as_ref().and_then(|c| c.1.get(&m.id)).and_then(|c| c.effort.clone());
            if let Some(e) = previous {
                m.effort = Some(e);
            }
        }
    }
    let map: std::collections::BTreeMap<String, ModelInfo> = models.iter().map(|m| (m.id.clone(), m.clone())).collect();
    save_model_cache(now, &map).map_err(|e| format!("could not write {}: {}", model_cache_path().display(), e))?;
    Ok(models)
}

/// 사용자가 고른 기본 effort 를 캐시에 기록한다(None 이면 지운다).
fn set_model_effort(model: &str, level: Option<&str>) {
    let (fetched_at, mut map) = load_model_cache().unwrap_or_else(|| (now_secs(), std::collections::BTreeMap::new()));
    let m = map.entry(model.to_string()).or_insert_with(|| ModelInfo { id: model.to_string(), ..ModelInfo::default() });
    m.effort = level.map(str::to_string);
    let _ = save_model_cache(fetched_at, &map);
}

fn with_model_cache_map<T>(f: impl FnOnce(&std::collections::BTreeMap<String, ModelInfo>) -> T) -> T {
    type CacheKey = (PathBuf, Option<(u128, u64)>);
    static CACHE: std::sync::Mutex<Option<(CacheKey, std::collections::BTreeMap<String, ModelInfo>)>> = std::sync::Mutex::new(None);
    let path = model_cache_path();
    let stamp = std::fs::metadata(&path).ok().and_then(|m| {
        let nanos = m
            .modified()
            .ok()?
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?
            .as_nanos();
        Some((nanos, m.len()))
    });
    let key = (path, stamp);
    let mut g = CACHE.lock().unwrap_or_else(|e| e.into_inner());
    if g.as_ref().map(|c| &c.0) != Some(&key) {
        *g = Some((key, load_model_cache().map(|c| c.1).unwrap_or_default()));
    }
    f(&g.as_ref().unwrap().1)
}

/// 프록시 라우트용 조회 — 경로·나노초 mtime·크기로 메모이제이션.
fn cached_model(id: &str) -> Option<ModelInfo> {
    with_model_cache_map(|m| m.get(id).cloned())
}

/// 요청한 effort 가 이 모델의 지원 집합에 없으면 가장 가까운 값으로(높은 쪽 우선), 집합을
/// 모르면 None 을 돌려줘 호출자가 빼게 한다. 집합이 비어 있으면(추론 없는 모델) None.
fn match_effort(requested: &str, levels: &[String]) -> Option<String> {
    let rank = |l: &str| EFFORT_ORDER.iter().position(|e| *e == l).unwrap_or(EFFORT_ORDER.len());
    if levels.is_empty() {
        return None;
    }
    if levels.iter().any(|l| l == requested) {
        return Some(requested.to_string());
    }
    let r = rank(requested);
    // 요청보다 낮거나 같은 것 중 가장 높은 것, 없으면 지원 집합에서 가장 낮은 것
    let lower: Vec<&String> = levels.iter().filter(|l| rank(l) <= r).collect();
    lower.iter().max_by_key(|l| rank(l)).map(|l| l.to_string()).or_else(|| levels.iter().min_by_key(|l| rank(l)).map(|l| l.to_string()))
}

/// 라우터(OmniRoute·9router 등)가 모델 id 앞에 붙이는 `<prefix>/` 를 방어적으로 벗긴다.
/// 접미사가 실제 모델로 확인될 때만 — Mistral 모델 id 에는 '/' 가 없다.
fn bare_model<'a>(model: &'a str, known: impl Fn(&str) -> bool) -> &'a str {
    match model.rsplit_once('/') {
        Some((_, rest)) if !rest.is_empty() && known(rest) => rest,
        _ => model,
    }
}

/// 캐시에서 본문 모델을 찾는다. 전체 id 를 먼저 찾고, 없을 때만 `prefix/model` 의 접미사로 찾는다.
fn resolve_cached(model: &str) -> Option<(String, ModelInfo)> {
    with_model_cache_map(|map| {
        if let Some(info) = map.get(model) {
            return Some((model.to_string(), info.clone()));
        }
        let bare = bare_model(model, |m| map.contains_key(m));
        map.get(bare).map(|info| (bare.to_string(), info.clone()))
    })
}

/// Anthropic thinking 의 budget_tokens → Mistral reasoning_effort 대략값.
/// Mistral 의 지원 집합은 모델마다 달라서, 이 값은 `apply_effort` 가 다시 맞춘다.
/// Claude Code 의 기본 31999 는 high, 최대(63999)는 max 로 간다.
fn effort_from_budget(budget: u64) -> &'static str {
    if budget == 0 {
        "medium"
    } else if budget <= 4096 {
        "low"
    } else if budget <= 16384 {
        "medium"
    } else if budget <= 32768 {
        "high"
    } else {
        "max"
    }
}

/// 요청 본문의 reasoning_effort 를 모델이 실제로 지원하는 값으로 맞춘다.
/// - 라우터가 보낸 값이 있으면 유지하되, 지원하지 않으면 가장 가까운 아래 값으로
/// - 없으면(`skip_default_effort` 가 아니면) `vibe-proxy provider` 로 고른 모델 기본값을 넣는다
/// - 모델의 지원 집합을 아직 모르면(프로브 전) 손대지 않는다
fn apply_effort_opts(obj: &mut Map<String, Value>, info: Option<&ModelInfo>, skip_default_effort: bool) {
    let Some(info) = info else { return };
    let requested = obj
        .get("reasoning_effort")
        .and_then(Value::as_str)
        .map(str::to_string);
    if info.probed && info.reasoning.is_empty() {
        // 프로브 결과 추론이 없는 모델 — 라우터가 습관적으로 붙인 effort 는 400 이 된다
        obj.remove("reasoning_effort");
        return;
    }
    if info.reasoning.is_empty() {
        return;
    }
    match requested {
        Some(r) => match match_effort(&r, &info.reasoning) {
            Some(level) => {
                obj.insert("reasoning_effort".into(), json!(level));
            }
            None => {
                obj.remove("reasoning_effort");
            }
        },
        None if !skip_default_effort => {
            if let Some(level) = info.effort.as_deref() {
                // 고른 기본값도 모델 집합에 맞춰 보낸다 — max 를 고른 모델이 max 를 안 받으면 high 로
                if let Some(mapped) = match_effort(level, &info.reasoning) {
                    obj.insert("reasoning_effort".into(), json!(mapped));
                }
            }
        }
        None => {}
    }
}

#[cfg(test)]
fn apply_effort(obj: &mut Map<String, Value>, info: Option<&ModelInfo>) {
    apply_effort_opts(obj, info, false);
}

fn apply_router_obj(obj: &mut Map<String, Value>, skip_default_effort: bool) {
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_default();
    let (bare, info) = match resolve_cached(&model) {
        Some((b, i)) => (b, Some(i)),
        None => (model.clone(), None),
    };
    if bare != model {
        obj.insert("model".into(), json!(bare));
    }
    apply_effort_opts(obj, info.as_ref(), skip_default_effort);
}

fn adapt_router_body_opts(body: &[u8], skip_default_effort: bool) -> Option<Vec<u8>> {
    let mut v: Value = serde_json::from_slice(body).ok()?;
    let obj = v.as_object_mut()?;
    apply_router_obj(obj, skip_default_effort);
    serde_json::to_vec(&v).ok()
}

/// 클라이언트 설정에 적을 base URL: 플래그 > 유닛 파일 > 기본값. 0.0.0.0 은 127.0.0.1 로.
fn provider_base_url(args: &[String]) -> String {
    let unit = std::fs::read_to_string(unit_path()).ok();
    let host = flag_value(args, "--host")
        .or_else(|| unit.as_deref().and_then(|t| unit_env(t, "VIBE_PROXY_HOST")))
        .unwrap_or_else(|| "127.0.0.1".into());
    let port = flag_value(args, "--port")
        .or_else(|| unit.as_deref().and_then(|t| unit_env(t, "PORT")))
        .unwrap_or_else(|| "8788".into());
    let host = match host.trim_start_matches('[').trim_end_matches(']') {
        "0.0.0.0" | "::" | "" => "127.0.0.1".to_string(),
        h => h.to_string(),
    };
    format!("http://{}:{}", host, port)
}

// ---- TUI ----------------------------------------------------------------------------

#[cfg(unix)]
mod tty {
    // struct termios 의 레이아웃은 OS 마다 다르다(필드 폭·c_line 유무·NCCS).
    //   Linux — tcflag_t/speed_t = u32, c_line 있음, c_cc[32]  (60 bytes)
    //   macOS  — tcflag_t/speed_t = u64, c_line 없음, c_cc[20]  (72 bytes)
    #[cfg(target_os = "macos")]
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Termios {
        c_iflag: u64,
        c_oflag: u64,
        c_cflag: u64,
        c_lflag: u64,
        c_cc: [u8; 20],
        c_ispeed: u64,
        c_ospeed: u64,
    }
    #[cfg(not(target_os = "macos"))]
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Termios {
        c_iflag: u32,
        c_oflag: u32,
        c_cflag: u32,
        c_lflag: u32,
        c_line: u8,
        c_cc: [u8; 32],
        c_ispeed: u32,
        c_ospeed: u32,
    }

    extern "C" {
        fn tcgetattr(fd: i32, t: *mut Termios) -> i32;
        fn tcsetattr(fd: i32, action: i32, t: *const Termios) -> i32;
        fn isatty(fd: i32) -> i32;
    }

    // ICANON·TCSANOW 은 OS 마다 값이 다르고, tcflag_t 자체가 Linux=u32 / macOS=u64 라
    // 마스크 상수의 타입도 함께 맞춘다(ECHO 0x8 · ISIG 0x1 · IXON 0x400 은 값이 같다)
    #[cfg(target_os = "macos")]
    type Tcflag = u64;
    #[cfg(not(target_os = "macos"))]
    type Tcflag = u32;
    #[cfg(target_os = "macos")]
    const ICANON: Tcflag = 0x100;
    #[cfg(not(target_os = "macos"))]
    const ICANON: Tcflag = 0x2;
    const ECHO: Tcflag = 0x8;
    const ISIG: Tcflag = 0x1;
    const IXON: Tcflag = 0x400;
    #[cfg(target_os = "macos")]
    const TCSANOW: i32 = 1;
    #[cfg(not(target_os = "macos"))]
    const TCSANOW: i32 = 0;

    /// raw 모드 가드 — Drop 에서 원상복구(Ctrl-C 도 0x03 바이트로 들어와 직접 처리).
    pub struct Raw {
        orig: Termios,
    }

    impl Raw {
        pub fn enter() -> Option<Raw> {
            unsafe {
                if isatty(0) == 0 || isatty(1) == 0 {
                    return None;
                }
                // tcgetattr 이 통째로 덮어쓸 버퍼일 뿐 — 필드 레이아웃과 무관하게 0으로 둔다.
                let mut orig: Termios = std::mem::zeroed();
                if tcgetattr(0, &mut orig) != 0 {
                    return None;
                }
                let mut raw = orig;
                raw.c_lflag &= !(ICANON | ECHO | ISIG);
                raw.c_iflag &= !IXON;
                if tcsetattr(0, TCSANOW, &raw) != 0 {
                    return None;
                }
                Some(Raw { orig })
            }
        }
    }

    impl Drop for Raw {
        fn drop(&mut self) {
            unsafe {
                tcsetattr(0, TCSANOW, &self.orig);
            }
        }
    }

    /// 에코만 끄는 가드(Drop 에서 복구) — 줄 편집·Ctrl-C 는 그대로. `login` 의 키 입력용.
    pub struct NoEcho {
        orig: Termios,
    }

    impl NoEcho {
        pub fn enter() -> Option<NoEcho> {
            unsafe {
                let mut orig: Termios = std::mem::zeroed();
                if isatty(0) == 0 || tcgetattr(0, &mut orig) != 0 {
                    return None;
                }
                let mut t = orig;
                t.c_lflag &= !ECHO;
                if tcsetattr(0, TCSANOW, &t) != 0 {
                    return None;
                }
                Some(NoEcho { orig })
            }
        }
    }

    impl Drop for NoEcho {
        fn drop(&mut self) {
            unsafe {
                tcsetattr(0, TCSANOW, &self.orig);
            }
        }
    }

    pub fn is_tty() -> bool {
        unsafe { isatty(0) != 0 && isatty(1) != 0 }
    }
}

#[cfg(not(unix))]
mod tty {
    pub struct Raw;
    impl Raw {
        pub fn enter() -> Option<Raw> {
            None
        }
    }
    pub struct NoEcho;
    impl NoEcho {
        pub fn enter() -> Option<NoEcho> {
            None
        }
    }
    pub fn is_tty() -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Key {
    Up,
    Down,
    Enter,
    Back,
    Backspace,
    Char(char),
    Quit,
    Other,
}

thread_local! {
    /// 한 번의 read 로 여러 키가 들어온 경우(붙여넣기·빠른 입력) 아직 소비하지 않은 바이트.
    static PENDING: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// 터미널에서 키 하나. 방향키는 ESC 시퀀스, Ctrl-C·Ctrl-D 는 종료.
fn read_key() -> Key {
    use std::io::Read;
    let mut buf: Vec<u8> = PENDING.with(|p| p.borrow_mut().drain(..).collect());
    if buf.is_empty() {
        let mut tmp = [0u8; 16];
        let n = std::io::stdin().read(&mut tmp).unwrap_or(0);
        if n == 0 {
            return Key::Quit;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let (used, key) = parse_key(&buf);
    PENDING.with(|p| p.borrow_mut().extend_from_slice(&buf[used..]));
    key
}

/// 버퍼 앞에서 키 하나를 해석해 (소비한 바이트 수, 키)를 돌려준다.
fn parse_key(b: &[u8]) -> (usize, Key) {
    match b {
        [0x1b, b'[', b'A', ..] | [0x1b, b'O', b'A', ..] => (3, Key::Up),
        [0x1b, b'[', b'5', b'~', ..] => (4, Key::Up),
        [0x1b, b'[', b'B', ..] | [0x1b, b'O', b'B', ..] => (3, Key::Down),
        [0x1b, b'[', b'6', b'~', ..] => (4, Key::Down),
        [0x1b, ..] => (1, Key::Back),
        [b'\r', ..] | [b'\n', ..] => (1, Key::Enter),
        [0x03, ..] | [0x04, ..] => (1, Key::Quit),
        [0x7f, ..] | [0x08, ..] => (1, Key::Backspace),
        [c, ..] if (0x20..0x7f).contains(c) => (1, Key::Char(*c as char)),
        [c, ..] if *c >= 0xc0 => {
            // UTF-8 다중 바이트: 리드 바이트로 길이를 정해 한 글자만 소비한다
            let n = match c {
                0xf0..=0xf4 => 4,
                0xe0..=0xef => 3,
                _ => 2,
            }
            .min(b.len());
            match std::str::from_utf8(&b[..n]) {
                Ok(s) => (
                    n,
                    s.chars()
                        .next()
                        .filter(|c| !c.is_control())
                        .map(Key::Char)
                        .unwrap_or(Key::Other),
                ),
                Err(_) => (1, Key::Other),
            }
        }
        _ => (1, Key::Other),
    }
}

/// 프레임 단위 다시 그리기: 지난 프레임 줄 수만큼 올라가 지우고 다시 찍는다(깜빡임 없음).
struct Screen {
    drawn: usize,
}

impl Screen {
    fn draw(&mut self, lines: &[String]) {
        let mut out = String::new();
        if self.drawn == 0 {
            out.push_str("\x1b[2J\x1b[H");
        } else {
            out.push_str(&format!("\x1b[{}A\r\x1b[J", self.drawn));
        }
        for l in lines {
            out.push_str(&clip_line(l, 100));
            out.push('\n');
        }
        out.push_str("\x1b[?25l");
        print!("{}", out);
        let _ = std::io::Write::flush(&mut std::io::stdout());
        self.drawn = lines.len();
    }
}

/// 긴 줄은 잘라서 한 줄이 두 줄로 접히지 않게 한다(한글 등 넓은 글자는 2 로 센다).
fn clip_line(s: &str, max: usize) -> String {
    let mut out = String::new();
    let mut w = 0;
    for c in s.chars() {
        let cw = if is_dense_script(c) { 2 } else { 1 };
        if w + cw > max {
            break;
        }
        out.push(c);
        w += cw;
    }
    out
}

const ROWS: usize = 12;

/// 선택 항목이 보이도록 스크롤 창의 시작 줄.
fn window_start(sel: usize, len: usize) -> usize {
    sel.saturating_sub(ROWS / 2).min(len.saturating_sub(ROWS))
}

enum View {
    Agents {
        sel: usize,
        note: Option<(usize, bool, Vec<String>)>,
    },
    Models {
        agent: usize,
        sel: usize,
        filter: String,
    },
}

fn print_written(w: &Written, home: &Path) {
    match &w.backup {
        Some(b) => println!("  wrote {}   (backup: {})", tilde(&w.path, home), tilde(b, home)),
        None => println!("  wrote {}", tilde(&w.path, home)),
    }
}

/// (id, 이름, 설치됨, 현재 vibe-proxy 모델) — 화면과 목록이 같은 데이터를 쓴다.
fn agent_rows(home: &Path, base: &str) -> Vec<(&'static str, &'static str, bool, Option<String>)> {
    AGENTS
        .iter()
        .map(|a| (a.0, a.1, agent_installed(home, a.0), agent_status(home, a.0, base)))
        .collect()
}

fn describe_status(status: &Option<String>) -> String {
    match status {
        Some(m) => format!("→ {}", m),
        None => "not set up for vibe-proxy".to_string(),
    }
}

/// 꺼 둔(off·restore) 에이전트면 그 사실을 덧붙인다.
fn describe_paused(id: &str, status: &Option<String>) -> String {
    let state = load_agents_state();
    match record_in(&state, id) {
        Some(r) if !r.applied && status.is_none() => format!("paused — was → {} (vibe-proxy on)", r.model),
        _ => describe_status(status),
    }
}

fn describe_route(id: &str) -> &'static str {
    match id {
        "claude" => "Anthropic Messages",
        "codex" => "OpenAI Responses",
        "goose" => "OpenAI chat (host-only base)",
        _ => "OpenAI chat",
    }
}

/// 모델 줄의 reasoning 표시: `none low medium high` 또는 `-`.
fn levels_label(m: &ModelInfo) -> String {
    if m.reasoning.is_empty() {
        "-".to_string()
    } else {
        m.reasoning.join(" ")
    }
}

#[allow(dead_code)]
fn context_label(m: &ModelInfo) -> String {
    match m.context {
        Some(c) => format!("context {}", c),
        None => "context ?".to_string(),
    }
}

/// 비대화형 목록: 감지 결과·현재 상태·건드릴 파일·모델( reasoning 집합 포함)·사용법.
fn provider_list(home: &Path, base: &str) {
    println!("vibe-proxy provider — agents on this machine   (base {})", base);
    println!();
    for (id, name, installed, status) in agent_rows(home, base) {
        let mark = if installed { "✓" } else { "·" };
        let inst = if installed { "" } else { "  (not installed)" };
        let files = agent_config_files(home, id)
            .iter()
            .map(|p| tilde(p, home))
            .collect::<Vec<_>>()
            .join(", ");
        println!(
            "  {} {:<16} {:<44} {}  [{}; {}]{}",
            mark,
            name,
            describe_paused(id, &status),
            files,
            describe_route(id),
            agent_base(id, base),
            inst
        );
    }
    println!();
    let key = load_key();
    match fetch_models(&base, key.as_deref()) {
        Ok(models) => {
            let line: Vec<String> = models
                .iter()
                .map(|m| {
                    let eff = m.effort.as_deref().map(|e| format!("*{}", e)).unwrap_or_default();
                    if m.reasoning.is_empty() {
                        format!("{}{}", m.id, eff)
                    } else {
                        format!("{}({}){}", m.id, m.reasoning.join("/"), eff)
                    }
                })
                .collect();
            println!("models   : {}", line.join(", "));
            println!("           (parentheses = reasoning levels the model accepts; * = the default the proxy injects)");
        }
        Err(e) => println!("models   : unavailable — {}", e),
    }
    println!("set one  : vibe-proxy provider <agent> <model>    menu: vibe-proxy provider    re-probe: vibe-proxy provider refresh");
}

/// 메뉴: 에이전트 목록 → 모델 목록(타이핑으로 필터) → 적용. q/Esc/Ctrl-C 로 나간다.
fn provider_tui(home: &Path, base: &str, refresh: bool) {
    let key = load_key();
    let mut screen = Screen { drawn: 0 };
    // 새 모델이면 reasoning 집합을 프로브한다 — 몇 초 걸리니 먼저 한 줄 보여준다
    let models = match ensure_model_cache(&base, key.as_deref(), refresh, &mut |n| {
        screen.draw(&[format!(" probing reasoning levels for {} models …", n)]);
    }) {
        Ok(m) if !m.is_empty() => m,
        Ok(_) => {
            eprintln!("the upstream lists no chat models");
            return;
        }
        Err(e) => {
            eprintln!("could not fetch the model list — {}", e);
            return;
        }
    };
    let mut rows = agent_rows(home, &base);
    let Some(raw) = tty::Raw::enter() else {
        provider_list(home, &base);
        eprintln!("\n(interactive picker needs a terminal)");
        return;
    };
    let first = rows.iter().position(|r| r.2).unwrap_or(0);
    let mut view = View::Agents { sel: first, note: None };
    loop {
        match &mut view {
            View::Agents { sel, note } => {
                let mut lines = vec![
                    format!(" vibe-proxy provider — which agent should use vibe-proxy?      base {}", base),
                    String::new(),
                ];
                for (n, (id, name, installed, status)) in rows.iter().enumerate() {
                    let cursor = if n == *sel { "›" } else { " " };
                    let mark = if *installed { "✓" } else { "·" };
                    let tail = if *installed { "" } else { "  (not installed)" };
                    lines.push(format!(
                        " {} {} {:<16} {:<44} {}{}",
                        cursor,
                        mark,
                        name,
                        describe_paused(id, status),
                        describe_route(id),
                        tail
                    ));
                }
                lines.push(String::new());
                if let Some((agent, ok, detail)) = note {
                    let (_, name, _, _) = rows[*agent];
                    lines.push(if *ok { format!("  ✓ {} configured", name) } else { format!("  ✗ {}", name) });
                    for d in detail {
                        lines.push(format!("    {}", d));
                    }
                    lines.push(String::new());
                }
                lines.push("  ↑/↓ move   Enter pick a model   q quit".to_string());
                screen.draw(&lines);
                match read_key() {
                    Key::Up => *sel = (*sel + rows.len() - 1) % rows.len(),
                    Key::Down => *sel = (*sel + 1) % rows.len(),
                    Key::Enter => view = View::Models { agent: *sel, sel: 0, filter: String::new() },
                    Key::Char('q') | Key::Back | Key::Quit => break,
                    _ => {}
                }
            }
            View::Models { agent, sel, filter } => {
                let (_, name, ..) = rows[*agent];
                let list: Vec<usize> = models
                    .iter()
                    .enumerate()
                    .filter(|(_, m)| filter.is_empty() || m.id.to_ascii_lowercase().contains(&filter.to_ascii_lowercase()))
                    .map(|(i, _)| i)
                    .collect();
                let len = list.len();
                *sel = (*sel).min(len.saturating_sub(1));
                let start = window_start(*sel, len);
                let mut lines = vec![format!(
                    " vibe-proxy provider › {} — pick a model      {} models      filter: \"{}\"",
                    name,
                    models.len(),
                    filter
                )];
                lines.push(String::new());
                if start > 0 {
                    lines.push(format!("    ↑ {} more", start));
                }
                for (n, &i) in list[start..].iter().take(ROWS).enumerate() {
                    let cursor = if start + n == *sel { "›" } else { " " };
                    lines.push(format!("   {} {:<30} {}", cursor, models[i].id, levels_label(&models[i])));
                }
                let shown = (len - start).min(ROWS);
                if start + shown < len {
                    lines.push(format!("    ↓ {} more", len - start - shown));
                }
                if len == 0 {
                    lines.push("    (no model matches)".to_string());
                }
                lines.push(String::new());
                lines.push("  ↑/↓ move   Enter set   type to filter   Esc back   Ctrl-C quit".to_string());
                screen.draw(&lines);
                match read_key() {
                    Key::Up if len > 0 => *sel = (*sel + len - 1) % len,
                    Key::Down if len > 0 => *sel = (*sel + 1) % len,
                    Key::Backspace => {
                        filter.pop();
                        *sel = 0;
                    }
                    Key::Char(c) => {
                        filter.push(c);
                        *sel = 0;
                    }
                    Key::Back => view = View::Agents { sel: *agent, note: None },
                    Key::Quit => break,
                    Key::Enter if len > 0 => {
                        // 모델을 고르면 level 화면 없이 바로 적용한다 — 모델 목록에는
                        // 모든 reasoning level 이 variants 로 들어가 에이전트 안에서 고를 수 있다.
                        let i = list[*sel];
                        let note = apply_and_note(home, &rows, *agent, &models[i], None, &base, key.as_deref());
                        rows = agent_rows(home, &base);
                        view = View::Agents { sel: *agent, note: Some(note) };
                    }
                    _ => {}
                }
            }
        }
    }
    drop(raw);
    println!("\x1b[?25h");
    provider_list(home, &base);
}

/// 적용하고 화면에 보여줄 메모를 만든다. id 는 사용하지 않지만 시그니처 통일을 위해 둔다.
#[allow(clippy::needless_pass_by_value)]
fn apply_and_note(
    home: &Path,
    rows: &[(&'static str, &'static str, bool, Option<String>)],
    agent: usize,
    model: &ModelInfo,
    level: Option<&str>,
    base: &str,
    key: Option<&str>,
) -> (usize, bool, Vec<String>) {
    let (id, _, _, _) = rows[agent];
    let setup = Setup { model, level, base, key };
    match apply_tracked(home, id, &setup) {
        Ok(written) => {
            let mut d = vec![format!(
                "model: {}   reasoning: {}   base URL: {}",
                model.id,
                level.map(|l| format!("→ {}", l)).unwrap_or_else(|| "upstream default".to_string()),
                agent_base(id, base)
            )];
            for w in &written {
                d.push(match &w.backup {
                    Some(b) => format!("wrote {}   (backup: {})", tilde(&w.path, home), tilde(b, home)),
                    None => format!("wrote {}", tilde(&w.path, home)),
                });
            }
            (agent, true, d)
        }
        Err(e) => (agent, false, vec![format!("{}", e)]),
    }
}

/// vibe-proxy provider                      메뉴(TTY 가 아니면 목록)
/// vibe-proxy provider list                 목록만
/// vibe-proxy provider refresh              reasoning 집합을 다시 프로브
/// vibe-proxy provider <agent> <model> [level]   바로 적용
fn cmd_provider(args: &[String]) {
    let home = home_dir();
    let base = provider_base_url(args);
    let key = load_key();
    match args.first().map(String::as_str) {
        None if tty::is_tty() => provider_tui(&home, &base, false),
        Some("list") | None => provider_list(&home, &base),
        Some("restore") => {
            // 기록된 에이전트를 원래 provider 로(인자 없으면 전부). 서비스는 건드리지 않는다.
            let results = restore_agents(&home, args.get(1).map(String::as_str));
            if results.is_empty() {
                println!("nothing to restore — no agent has a vibe-proxy record yet.");
                println!("  (run `vibe-proxy provider <agent> <model>` once; it remembers the previous provider so `off` can restore it)");
            } else {
                print_agent_changes(&results, "restored");
                println!("  (`vibe-proxy on` or `vibe-proxy provider <agent> <model>` switches back)");
            }
        }
        Some("refresh") => {
            println!("probing reasoning levels for every model …");
            match ensure_model_cache(&base, key.as_deref(), true, &mut |n| println!("  probing {} models", n)) {
                Ok(models) => {
                    println!("✓ {} models cached in {}", models.len(), tilde(&model_cache_path(), &home));
                    for m in &models {
                        println!("  {:<30} {}", m.id, levels_label(m));
                    }
                }
                Err(e) => {
                    eprintln!("✗ {}", e);
                    std::process::exit(1);
                }
            }
        }
        Some("effort") => {
            // 라우터(OmniRoute·9router)가 reasoning_effort 를 떼고 보내도 쓸 모델 기본값.
            let model = args.get(1).map(|m| m.trim()).filter(|m| !m.is_empty());
            let level = args.get(2).map(|l| l.trim());
            match (model, level) {
                (Some(m), Some("off")) => {
                    set_model_effort(m, None);
                    println!("✓ {} → no default reasoning_effort (upstream default)", m);
                }
                (Some(m), Some(l)) => {
                    if !EFFORT_ORDER.contains(&l) {
                        eprintln!("✗ unknown level {:?} — one of: {}", l, EFFORT_ORDER.join(", "));
                        std::process::exit(2);
                    }
                    set_model_effort(m, Some(l));
                    match cached_model(m) {
                        Some(c) if c.probed && c.reasoning.is_empty() => {
                            println!(
                                "✓ {} → {} (model was probed with no reasoning support — requests will omit reasoning_effort)",
                                m, l
                            );
                        }
                        Some(c) if !c.reasoning.is_empty() => {
                            if !c.reasoning.iter().any(|x| x == l) {
                                let to = match_effort(l, &c.reasoning).unwrap_or_else(|| l.to_string());
                                println!(
                                    "✓ {} → {} — not in this model's set ({}); requests will be clamped to {}",
                                    m,
                                    l,
                                    c.reasoning.join(", "),
                                    to
                                );
                            } else {
                                println!("✓ {} → {}", m, l);
                            }
                        }
                        _ => {
                            println!(
                                "✓ {} → {} (run `vibe-proxy provider refresh` so unsupported values can be clamped)",
                                m, l
                            );
                        }
                    }
                }
                (Some(m), None) => match cached_model(m) {
                    Some(c) => println!(
                        "{}: default {} · supports {}",
                        m,
                        c.effort.as_deref().unwrap_or("none"),
                        if !c.reasoning.is_empty() {
                            c.reasoning.join(", ")
                        } else if c.probed {
                            "none (no reasoning support)".to_string()
                        } else {
                            "unknown (run `vibe-proxy provider refresh`)".to_string()
                        }
                    ),
                    None => println!("{} is not in the model cache — run `vibe-proxy provider refresh` first", m),
                },
                _ => {
                    let cache = load_model_cache().map(|c| c.1).unwrap_or_default();
                    if cache.is_empty() {
                        println!("no model cache yet — run `vibe-proxy provider refresh`");
                    } else {
                        for (id, c) in &cache {
                            println!(
                                "  {:<32} {:<8} {}",
                                id,
                                c.effort.as_deref().unwrap_or("-"),
                                c.reasoning.join(",")
                            );
                        }
                        println!("\nset: vibe-proxy provider effort <model> <level>   clear: … <model> off");
                    }
                }
            }
        }
        Some(id) if AGENTS.iter().any(|a| a.0 == id) => {
            let Some(model) = args.get(1).filter(|m| !m.is_empty()) else {
                eprintln!("usage: vibe-proxy provider {} <model> [level]   (list: vibe-proxy provider list)", id);
                std::process::exit(2);
            };
            let models = match ensure_model_cache(&base, key.as_deref(), false, &mut |_| {}) {
                Ok(m) => m,
                Err(e) => {
                    eprintln!("✗ {}", e);
                    std::process::exit(1);
                }
            };
            // id 를 먼저 정확히 찾는다 — 별칭 여럿이 같은 name(zai-glm-5-3 등)을 공유한다
            let Some(info) = models
                .iter()
                .find(|m| m.id == *model)
                .or_else(|| models.iter().find(|m| m.name == *model))
            else {
                eprintln!("✗ unknown model: {}   (list: vibe-proxy provider list)", model);
                std::process::exit(2);
            };
            let level = args.get(2).map(String::as_str);
            if let Some(l) = level {
                if !info.reasoning.iter().any(|x| x == l) {
                    eprintln!(
                        "✗ {} does not accept reasoning level {:?} — it supports: {}",
                        info.id,
                        l,
                        levels_label(info)
                    );
                    std::process::exit(2);
                }
            }
            match apply_tracked(&home, id, &Setup { model: info, level, base: &base, key: key.as_deref() }) {
                Ok(written) => {
                    println!(
                        "✓ {} → {}{}",
                        agent_name(id),
                        info.id,
                        level.map(|l| format!("   reasoning: {}", l)).unwrap_or_default()
                    );
                    for w in &written {
                        print_written(w, &home);
                    }
                    println!("  base URL: {}", agent_base(id, &base));
                }
                Err(e) => {
                    eprintln!("✗ {}: {}", agent_name(id), e);
                    std::process::exit(1);
                }
            }
        }
        Some(other) => {
            eprintln!(
                "unknown agent: {}  (supported: {})",
                other,
                AGENTS.iter().map(|a| a.0).collect::<Vec<_>>().join(", ")
            );
            std::process::exit(2);
        }
    }
}

// ---------------------------------------------------------------------------
// 프록시 코어
// ---------------------------------------------------------------------------

struct RequestHead {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    content_length: u64,
    chunked: bool,
    expect_continue: bool,
    http_10: bool,
    close_after: bool,
}

fn header_get<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

fn read_line_capped(reader: &mut impl BufRead, cap: usize) -> std::io::Result<String> {
    let mut out = String::new();
    let mut byte = [0u8; 1];
    loop {
        match reader.read(&mut byte)? {
            0 => break,
            _ => {
                out.push(byte[0] as char);
                if byte[0] == b'\n' {
                    break;
                }
                if out.len() > cap {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "line too long",
                    ));
                }
            }
        }
    }
    Ok(out)
}

fn read_head(reader: &mut impl BufRead) -> std::io::Result<Option<RequestHead>> {
    let line = read_line_capped(reader, HEAD_CAP)?;
    if line.is_empty() {
        return Ok(None);
    }
    let line = line.trim_end_matches(['\r', '\n']);
    let mut parts = line.splitn(3, ' ');
    let method = parts.next().unwrap_or("").to_string();
    if method.is_empty() {
        return Ok(None);
    }
    let path = parts.next().unwrap_or("/").to_string();
    let version = parts.next().unwrap_or("HTTP/1.1").to_string();

    let mut headers: Vec<(String, String)> = Vec::new();
    let mut total = line.len();
    loop {
        let hl = read_line_capped(reader, HEAD_CAP)?;
        if hl.is_empty() {
            break;
        }
        total += hl.len();
        if total > HEAD_CAP {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "head too large",
            ));
        }
        let hl = hl.trim_end_matches(['\r', '\n']);
        if hl.is_empty() {
            break;
        }
        if let Some((k, v)) = hl.split_once(':') {
            headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }

    let chunked = header_get(&headers, "transfer-encoding")
        .map(|v| v.to_ascii_lowercase().contains("chunked"))
        .unwrap_or(false);
    let content_length = match header_get(&headers, "content-length") {
        Some(_) if chunked => 0,
        Some(v) => v.parse::<u64>().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid content-length")
        })?,
        None => 0,
    };
    let expect_continue = header_get(&headers, "expect")
        .map(|v| v.eq_ignore_ascii_case("100-continue"))
        .unwrap_or(false);
    let conn_close = header_get(&headers, "connection")
        .map(|v| v.to_ascii_lowercase().contains("close"))
        .unwrap_or(false);
    let http_10 = version == "HTTP/1.0";
    let close_after = conn_close || http_10;

    Ok(Some(RequestHead {
        method,
        path,
        headers,
        content_length,
        chunked,
        expect_continue,
        http_10,
        close_after,
    }))
}

/// 프록시가 연결을 받는지 확인(컨테이너 HEALTHCHECK 용 — 셸·curl 없는 이미지에서도 동작).
/// PORT 를 따르고 127.0.0.1 로 붙는다(컨테이너 안에서는 0.0.0.0 바인드라 닿는다).
fn cmd_health() {
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8788);
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    match TcpStream::connect_timeout(&addr, Duration::from_secs(2)) {
        Ok(_) => println!("ok: 127.0.0.1:{} reachable", port),
        Err(e) => {
            eprintln!("unhealthy: 127.0.0.1:{}: {}", port, e);
            std::process::exit(1);
        }
    }
}

/// SIGTERM·SIGINT 에 바로 종료. 컨테이너에서 PID 1 은 핸들러가 없는 시그널을 커널이 무시하므로
/// 이게 없으면 `docker stop` 이 유예 시간(10초)을 다 기다린 뒤 SIGKILL 로 끝난다.
/// 종료 코드는 시그널로 죽었을 때와 같은 128+signum.
#[cfg(unix)]
fn exit_on_term_signals() {
    extern "C" {
        fn signal(signum: i32, handler: usize) -> usize;
        fn _exit(code: i32) -> !;
    }
    extern "C" fn on_signal(signum: i32) {
        unsafe { _exit(128 + signum) }
    }
    unsafe {
        signal(15 /* SIGTERM */, on_signal as *const () as usize);
        signal(2 /* SIGINT */, on_signal as *const () as usize);
    }
}

fn run_proxy(args: &[String]) {
    #[cfg(unix)]
    exit_on_term_signals();
    let host = flag_value(args, "--host")
        .or_else(|| std::env::var("VIBE_PROXY_HOST").ok())
        .unwrap_or_else(|| "127.0.0.1".into());
    let port: u16 = flag_value(args, "--port")
        .or_else(|| std::env::var("PORT").ok())
        .and_then(|p| p.parse().ok())
        .unwrap_or(8788);
    let upstream = std::env::var("VIBE_PROXY_UPSTREAM")
        .unwrap_or_else(|_| "https://api.mistral.ai".into());
    let upstream = upstream.trim_end_matches('/').to_string();

    let listener = match TcpListener::bind((host.as_str(), port)) {
        Ok(l) => l,
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            eprintln!("vibe-proxy bind {}:{} failed: address already in use", host, port);
            if service_active() {
                eprintln!("\nthe vibe-proxy service is already running — nothing to do.");
                eprintln!("  status : vibe-proxy state");
                eprintln!("  stop   : vibe-proxy off");
                eprintln!("  second instance: vibe-proxy run --port 8789");
            } else {
                eprintln!("\nanother process is using this port. find it:");
                eprintln!("  ss -tlnp | grep :{}", port);
                eprintln!("or run on a different port: vibe-proxy run --port 8789");
            }
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("vibe-proxy bind {}:{} failed: {}", host, port, e);
            std::process::exit(1);
        }
    };
    eprintln!("vibe-proxy {} listening on {}:{}", VERSION, host, port);

    let upstream = Arc::new(upstream);
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(s) => s,
            Err(_) => continue,
        };
        let upstream = Arc::clone(&upstream);
        let _ = std::thread::Builder::new()
            .stack_size(STACK_SIZE)
            .spawn(move || {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    handle_connection(stream, &upstream)
                }));
            });
    }
}

fn handle_connection(client: TcpStream, upstream: &str) {
    let _ = client.set_read_timeout(Some(IO_TIMEOUT));
    let _ = client.set_write_timeout(Some(IO_TIMEOUT));
    let _ = client.set_nodelay(true);
    let write_side = match client.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut writer = write_side;
    let mut reader = BufReader::new(client);

    loop {
        let head = match read_head(&mut reader) {
            Ok(Some(h)) => h,
            _ => return,
        };

        if head.expect_continue {
            let _ = writer.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
            let _ = writer.flush();
        }

        let body: Vec<u8> = if head.chunked {
            match read_chunked_body(&mut reader, BODY_CAP) {
                Ok(b) => b,
                Err(e) if e.to_string() == "too large" => {
                    let _ = writer.write_all(
                        b"HTTP/1.1 413 Payload Too Large\r\ncontent-type: text/plain\r\nconnection: close\r\n\r\nbody too large",
                    );
                    return;
                }
                Err(_) => {
                    let _ = writer.write_all(
                        b"HTTP/1.1 400 Bad Request\r\ncontent-type: text/plain\r\nconnection: close\r\n\r\nmalformed chunked body",
                    );
                    return;
                }
            }
        } else {
            if head.content_length > BODY_CAP {
                let _ = writer.write_all(
                    b"HTTP/1.1 413 Payload Too Large\r\ncontent-type: text/plain\r\nconnection: close\r\n\r\nbody too large",
                );
                return;
            }
            let mut body: Vec<u8> = Vec::with_capacity(head.content_length as usize);
            if head.content_length > 0 {
                body.resize(head.content_length as usize, 0);
                if reader.read_exact(&mut body).is_err() {
                    return;
                }
            }
            body
        };

        let close_after = head.close_after;
        if forward_one(&head, &body, upstream, &mut writer).is_err() {
            return;
        }
        if close_after {
            return;
        }
    }
}

trait ReadWrite: Read + Write + Send {}
impl<T: Read + Write + Send> ReadWrite for T {}

static TLS_CONFIG: std::sync::OnceLock<Arc<rustls::ClientConfig>> = std::sync::OnceLock::new();

#[derive(Debug, PartialEq, Eq)]
struct Upstream {
    scheme: String,
    tcp_host: String,
    port: u16,
    host_header: String,
    base_path: String,
}

fn parse_upstream(upstream: &str) -> std::io::Result<Upstream> {
    let invalid_in = |m: &str| std::io::Error::new(std::io::ErrorKind::InvalidInput, m);
    let (scheme, rest) = upstream
        .split_once("://")
        .map(|(s, r)| (s.to_ascii_lowercase(), r))
        .unwrap_or(("https".to_string(), upstream));
    let (authority, raw_path) = rest
        .split_once('/')
        .map(|(a, p)| (a, format!("/{}", p)))
        .unwrap_or((rest, String::new()));
    let base_path = raw_path.trim_end_matches('/').to_string();
    let default_port = if scheme == "http" { 80 } else { 443 };
    let (tcp_host, port) = if authority.starts_with('[') {
        let end = authority.find(']').ok_or_else(|| invalid_in("invalid IPv6 upstream"))?;
        let host = authority[1..end].to_string();
        let after = &authority[end + 1..];
        let port = if let Some(p) = after.strip_prefix(':') {
            p.parse::<u16>().map_err(|_| invalid_in("invalid upstream port"))?
        } else if after.is_empty() {
            default_port
        } else {
            return Err(invalid_in("invalid IPv6 upstream"));
        };
        (host, port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        let port = p.parse::<u16>().map_err(|_| invalid_in("invalid upstream port"))?;
        (h.to_string(), port)
    } else {
        (authority.to_string(), default_port)
    };
    if tcp_host.is_empty() {
        return Err(invalid_in("empty upstream host"));
    }
    Ok(Upstream {
        scheme,
        tcp_host,
        port,
        host_header: authority.to_string(),
        base_path,
    })
}

fn connect_upstream(upstream: &str) -> std::io::Result<Box<dyn ReadWrite>> {
    let up = parse_upstream(upstream)?;

    let tcp = TcpStream::connect((up.tcp_host.as_str(), up.port))?;
    tcp.set_read_timeout(Some(IO_TIMEOUT))?;
    tcp.set_write_timeout(Some(IO_TIMEOUT))?;
    tcp.set_nodelay(true)?;

    if up.scheme == "http" {
        return Ok(Box::new(tcp));
    }
    let name = rustls::pki_types::ServerName::try_from(up.tcp_host)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("{}", e)))?;
    let config = TLS_CONFIG
        .get_or_init(|| {
            let roots = rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .expect("tls versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
            cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
            Arc::new(cfg)
        })
        .clone();
    let client = rustls::ClientConnection::new(config, name)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("{}", e)))?;
    Ok(Box::new(rustls::StreamOwned::new(client, tcp)))
}

// ---------------------------------------------------------------------------
// 업스트림 요청을 공식 Vibe CLI 와 같은 모양으로 — vibe 3.1.5(mistralai SDK 3.5.0) 소스 기준
//
// CLI 는 chat/completions 에 User-Agent `mistral-client-python/Mistral-Vibe/<버전>`,
// Accept 를 스트림이면 text/event-stream, 아니면 application/json 로 보내고 본문에
// metadata{call_source, call_type, host_kind, version, os, arch, os_version,
// agent_entrypoint, agent_version, client_name, client_version, session_id, message_id}
// 를 전부 문자열로 넣는다. 프록시가 Vibe 경로를 대신 타는 이상 같은 모양을 유지한다.
// ---------------------------------------------------------------------------

/// 설치된 vibe CLI 의 버전(한 번만 조사). VIBE_PROXY_VIBE_VERSION 로 재정의, 없으면 조사한 버전.
fn vibe_version() -> &'static str {
    static V: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    V.get_or_init(|| {
        if let Ok(v) = std::env::var("VIBE_PROXY_VIBE_VERSION") {
            if !v.trim().is_empty() {
                return v.trim().to_string();
            }
        }
        std::process::Command::new("vibe")
            .arg("--version")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.split_whitespace().nth(1).map(str::to_string))
            .unwrap_or_else(|| "3.1.5".to_string())
    })
}

fn vibe_user_agent() -> String {
    format!("mistral-client-python/Mistral-Vibe/{}", vibe_version())
}

/// CLI 의 get_platform_id 와 같은 값(darwin·linux·windows).
fn platform_id() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    }
}

/// CLI 의 get_platform_version 과 비슷하게: linux 는 배포판 PRETTY_NAME, 없으면 커널 릴리스.
fn os_version() -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        if let Ok(s) = std::fs::read_to_string("/etc/os-release") {
            for l in s.lines() {
                if let Some(v) = l.strip_prefix("PRETTY_NAME=") {
                    return Some(v.trim_matches('"').to_string());
                }
            }
        }
        return std::fs::read_to_string("/proc/sys/kernel/osrelease").ok().map(|s| s.trim().to_string());
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// FNV-1a 64 두 줄로 만든 UUID 모양 id — 세션·메시지 식별용(내용 기반 결정론).
fn content_id(text: &str) -> String {
    let fnv = |seed: u64, salt: u64, bytes: &[u8]| -> u64 {
        let mut h = seed ^ salt;
        for &b in bytes {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    };
    let b = text.as_bytes();
    let h1 = fnv(0x6c62272e07bb0142, 0x9e, b);
    let h2 = fnv(0x6c62272e07bb0142, 0x5b, b);
    let hex = format!("{:016x}{:016x}", h1, h2);
    format!("{}-{}-{}-{}-{}", &hex[0..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..32])
}

/// 메시지 하나의 사용자 텍스트(OpenAI 형식: 문자열 또는 파트 배열).
fn message_text(m: &Value) -> String {
    match m.get("content") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter(|p| p.get("type").and_then(Value::as_str).map(|t| t.ends_with("text")).unwrap_or(false))
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// (role, 텍스트) 목록 — chat/completions 의 messages 와 Responses API 의 input 둘 다.
fn conversation(obj: &Map<String, Value>) -> Vec<(String, String)> {
    if let Some(msgs) = obj.get("messages").and_then(Value::as_array) {
        return msgs
            .iter()
            .map(|m| (vstr(m, "role").unwrap_or("").to_string(), message_text(m)))
            .collect();
    }
    // Responses: {"type":"message","role":"user","content":[{"type":"input_text","text":…}]},
    // {"type":"function_call_output", …} 는 tool 결과
    match obj.get("input") {
        Some(Value::Array(items)) => items
            .iter()
            .map(|it| match vstr(it, "type") {
                Some("function_call_output") => ("tool".to_string(), String::new()),
                Some("message") => (vstr(it, "role").unwrap_or("").to_string(), message_text(it)),
                _ => (String::new(), String::new()),
            })
            .collect(),
        Some(Value::String(s)) => vec![("user".to_string(), s.clone())],
        _ => Vec::new(),
    }
}

/// CLI 가 본문에 넣는 metadata. 클라이언트가 보낸 metadata 필드는 보존하고 CLI 필드를 채운다.
/// call_type: 마지막이 tool 결과면 secondary_call, 아니면 main_call(CLI 의 request_call_type 기준).
/// session_id 는 첫 user 메시지, message_id 는 마지막 user 메시지의 내용 id — 대화 중 일정.
fn vibe_metadata(obj: &Map<String, Value>) -> Map<String, Value> {
    let mut md = match obj.get("metadata") {
        Some(Value::Object(m)) => m.clone(),
        _ => Map::new(),
    };
    let conv = conversation(obj);
    let last_role = conv.last().map(|(r, _)| r.as_str()).unwrap_or("");
    let s = |v: &str| Value::String(v.to_string());
    md.insert("call_source".into(), s("vibe_code"));
    md.insert("call_type".into(), s(if last_role == "tool" { "secondary_call" } else { "main_call" }));
    md.insert("host_kind".into(), s("local"));
    md.insert("version".into(), s(vibe_version()));
    md.insert("os".into(), s(platform_id()));
    md.insert("arch".into(), s(&std::env::consts::ARCH.to_ascii_lowercase()));
    if let Some(v) = os_version() {
        md.insert("os_version".into(), s(&v));
    }
    md.insert("agent_entrypoint".into(), s("cli"));
    md.insert("agent_version".into(), s(vibe_version()));
    md.insert("client_name".into(), s("vibe_client"));
    md.insert("client_version".into(), s(vibe_version()));
    let users: Vec<&str> = conv.iter().filter(|(r, _)| r == "user").map(|(_, t)| t.as_str()).collect();
    if let Some(first) = users.first() {
        md.insert("session_id".into(), s(&content_id(first)));
    }
    if let Some(last) = users.last() {
        md.insert("message_id".into(), s(&content_id(last)));
    }
    md
}

/// Mistral 이 chat/completions 에서 422 extra_forbidden 으로 거부하는 OpenAI 전용 최상위 필드.
/// 엄격한 OpenAI 클라이언트(pi·OpenAI SDK 등)가 기본으로 보내는 것들 — /openai 호환 경로에서 뺀다.
const OPENAI_ONLY_FIELDS: &[&str] = &[
    "store",
    "user",
    "seed",
    "web_search_options",
    "safety_identifier",
    "service_tier",
    "verbosity",
    "prediction",
    "modalities",
    "audio",
];

fn apply_compat_obj(obj: &mut Map<String, Value>) {
    if let Some(msgs) = obj.get_mut("messages").and_then(|m| m.as_array_mut()) {
        for m in msgs.iter_mut() {
            if let Some(o) = m.as_object_mut() {
                for k in ["model_id", "reasoning_content", "refusal", "annotations", "audio"] {
                    o.remove(k);
                }
                if o.get("role").and_then(Value::as_str) == Some("developer") {
                    o.insert("role".into(), json!("system"));
                }
            }
        }
    }
    for k in OPENAI_ONLY_FIELDS {
        obj.remove(*k);
    }
    if let Some(v) = obj.remove("max_completion_tokens") {
        if !v.is_null() {
            obj.entry("max_tokens").or_insert(v);
        }
    }
}

fn prepare_chat_body(body: &[u8], compat: bool, apply_router: bool) -> Option<(Vec<u8>, bool)> {
    let mut obj = match serde_json::from_slice::<Value>(body).ok()? {
        Value::Object(map) => map,
        _ => return None,
    };
    if compat {
        apply_compat_obj(&mut obj);
    }
    if apply_router {
        apply_router_obj(&mut obj, false);
    }
    let md = vibe_metadata(&obj);
    obj.insert("metadata".into(), Value::Object(md));
    let stream = obj.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let out = serde_json::to_vec(&Value::Object(obj)).ok()?;
    Some((out, stream))
}

/// /openai 호환 경로의 chat/completions 본문 준비: metadata.call_source 주입과
/// 함께, 업스트림이 금지하는 역주행 필드(model_id·reasoning_content 등)와
/// OpenAI 전용 필드를 제거하고 role="developer" 를 "system" 으로 바꾼다.
#[cfg(test)]
fn compat_prepare_body(body: &[u8]) -> Option<Vec<u8>> {
    prepare_chat_body(body, true, false).map(|(b, _)| b)
}

/// 응답 본문 변환기: SSE 는 줄 단위(line/end), 아니면 본문 전체(body).
/// 기본 구현은 무변환 통과.
trait LineTransform {
    fn line(&mut self, l: &[u8]) -> Vec<u8> {
        l.to_vec()
    }
    fn end(&mut self) -> Vec<u8> {
        Vec::new()
    }
    fn body(&mut self, b: &[u8]) -> Vec<u8> {
        b.to_vec()
    }
}

/// /openai: content 파트 배열을 표준 문자열로 평탄화.
struct OpenaiTransform;

impl LineTransform for OpenaiTransform {
    fn line(&mut self, l: &[u8]) -> Vec<u8> {
        transform_sse_line(l)
    }
    fn body(&mut self, b: &[u8]) -> Vec<u8> {
        transform_json_body(b).unwrap_or_else(|| b.to_vec())
    }
}

fn write_framed(w: &mut impl Write, data: &[u8], chunked: bool) -> std::io::Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    if chunked {
        write_chunk(w, data)
    } else {
        w.write_all(data)
    }
}

/// 호환 경로의 응답 릴레이.
/// SSE 라면 줄 단위로 변환해 흘려보내고, 아니면 본문 전체를 모아 한 번에 변환한다.
#[cfg(test)]
fn compat_relay<R: BufRead, W: Write>(
    ureader: &mut R,
    ucl: Option<u64>,
    uchunked: bool,
    sse: bool,
    writer: &mut W,
    tr: &mut dyn LineTransform,
) -> std::io::Result<u64> {
    compat_relay_framed(ureader, ucl, uchunked, sse, writer, tr, true)
}

fn compat_relay_framed<R: BufRead, W: Write>(
    ureader: &mut R,
    ucl: Option<u64>,
    uchunked: bool,
    sse: bool,
    writer: &mut W,
    tr: &mut dyn LineTransform,
    chunked_out: bool,
) -> std::io::Result<u64> {
    const PLAIN_CAP: usize = 128 * 1024 * 1024;
    let mut total: u64 = 0;
    let mut buf = vec![0u8; 16384];
    let mut plain: Vec<u8> = Vec::new();
    let mut line: Vec<u8> = Vec::new();

    let mut on_payload = |payload: &[u8], writer: &mut W| -> std::io::Result<()> {
        if sse {
            line.extend_from_slice(payload);
            while let Some(pos) = line.iter().position(|&b| b == b'\n') {
                let l: Vec<u8> = line.drain(..=pos).collect();
                // 변환 결과가 빈 줄(흘려보낸 이벤트 등)이면 쓰지 않는다 —
                // 빈 청크는 곧 청크 본문의 끝("0\r\n\r\n")이라 응답이 끊긴다
                let out = tr.line(&l);
                write_framed(writer, &out, chunked_out)?;
            }
        } else {
            if plain.len().saturating_add(payload.len()) > PLAIN_CAP {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "too large"));
            }
            plain.extend_from_slice(payload);
        }
        Ok(())
    };

    if let Some(cl) = ucl {
        let mut left = cl;
        while left > 0 {
            let want = buf.len().min(left as usize);
            let n = ureader.read(&mut buf[..want])?;
            if n == 0 {
                break;
            }
            on_payload(&buf[..n], writer)?;
            total += n as u64;
            left -= n as u64;
        }
    } else if uchunked {
        total = stream_chunked(ureader, None, false, |slice| on_payload(slice, writer))?;
    } else {
        loop {
            let n = ureader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            on_payload(&buf[..n], writer)?;
            total += n as u64;
        }
    }

    if sse {
        if !line.is_empty() {
            let out = tr.line(&line);
            write_framed(writer, &out, chunked_out)?;
        }
        let tail = tr.end();
        write_framed(writer, &tail, chunked_out)?;
    } else if !plain.is_empty() {
        let out = tr.body(&plain);
        write_framed(writer, &out, chunked_out)?;
    }
    Ok(total)
}

/// choices[].delta / choices[].message 의 content 파트 배열을 표준 문자열로 평탄화한다.
/// text 파트는 content 로, thinking 파트는 reasoning_content 로 합친다.
fn flatten_target(target: &mut serde_json::Value) {
    let parts: Vec<serde_json::Value> = {
        let obj = match target.as_object() {
            Some(o) => o,
            None => return,
        };
        match obj.get("content") {
            Some(serde_json::Value::Array(a)) => a.clone(),
            _ => return, // 이미 문자열이면 그대로
        }
    };
    let mut text = String::new();
    let mut thinking = String::new();
    for part in &parts {
        let po = match part.as_object() {
            Some(o) => o,
            None => continue,
        };
        match po.get("type").and_then(|t| t.as_str()) {
            Some("text") => {
                if let Some(t) = po.get("text").and_then(|t| t.as_str()) {
                    text.push_str(t);
                }
            }
            Some("thinking") => match po.get("thinking") {
                Some(Value::String(t)) => thinking.push_str(t),
                Some(Value::Array(items)) => {
                    for it in items {
                        if let Some(t) = it.get("text").and_then(|t| t.as_str()) {
                            thinking.push_str(t);
                        }
                    }
                }
                _ => {}
            },
            _ => {}
        }
    }
    let obj = match target.as_object_mut() {
        Some(o) => o,
        None => return,
    };
    obj.insert("content".into(), serde_json::Value::String(text));
    if !thinking.is_empty() {
        obj.insert("reasoning_content".into(), serde_json::Value::String(thinking));
    }
}

fn transform_openai_json(v: &mut serde_json::Value) {
    let choices = match v.get_mut("choices").and_then(|c| c.as_array_mut()) {
        Some(c) => c,
        None => return,
    };
    for choice in choices.iter_mut() {
        for key in ["delta", "message"] {
            if let Some(t) = choice.get_mut(key) {
                flatten_target(t);
            }
        }
    }
}

fn transform_json_body(body: &[u8]) -> Option<Vec<u8>> {
    let mut v = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    transform_openai_json(&mut v);
    serde_json::to_vec(&v).ok()
}

/// SSE 한 줄(data: {...})을 변환한다. data 줄이 아니거나 파식이 안 되면 원본 그대로.
fn transform_sse_line(line: &[u8]) -> Vec<u8> {
    let s = match std::str::from_utf8(line) {
        Ok(s) => s,
        Err(_) => return line.to_vec(),
    };
    if !s.starts_with("data:") {
        return line.to_vec();
    }
    let payload = s[5..].trim();
    if payload.is_empty() || payload == "[DONE]" {
        return line.to_vec();
    }
    let mut v = match serde_json::from_str::<serde_json::Value>(payload) {
        Ok(v) => v,
        Err(_) => return line.to_vec(),
    };
    transform_openai_json(&mut v);
    format!("data: {}\n", v).into_bytes()
}

// ---------------------------------------------------------------------------
// /claude 호환 경로: Anthropic Messages API ↔ Mistral chat/completions 왕복 변환
// ---------------------------------------------------------------------------

use serde_json::{json, Map, Value};

fn codex_prepare_body_with_stream(body: &[u8]) -> Option<(Vec<u8>, bool)> {
    let value: Value = serde_json::from_slice(body).ok()?;
    let mut obj = match value {
        Value::Object(map) => map,
        _ => return None,
    };
    if let Some(tools) = obj.get_mut("tools").and_then(|t| t.as_array_mut()) {
        tools.retain(|t| vstr(t, "type") == Some("function"));
        if tools.is_empty() {
            obj.remove("tools");
            obj.remove("tool_choice");
        }
    }
    // reasoning.effort: 캐시에 이 모델의 지원 집합이 있으면 맞춰 보내고(Codex 의 xhigh 등은
    // 모델이 거부한다), 요청에 없고 provider effort 기본값이 있으면 넣는다.
    let model = obj.get("model").and_then(Value::as_str).unwrap_or("").to_string();
    let (bare, info) = match resolve_cached(&model) {
        Some((b, i)) => (b, Some(i)),
        None => (model.clone(), None),
    };
    if bare != model {
        obj.insert("model".into(), json!(bare));
    }
    let default_effort = info.as_ref().and_then(|m| m.effort.clone());
    let levels: Vec<String> = info.map(|m| m.reasoning).unwrap_or_default();
    if let Some(r) = obj.get_mut("reasoning").and_then(|r| r.as_object_mut()) {
        let requested = r.get("effort").and_then(Value::as_str).map(str::to_string);
        let mapped = match requested {
            Some(e) => match_effort(&e, &levels),
            None => default_effort.as_deref().and_then(|e| match_effort(e, &levels)),
        };
        match mapped {
            Some(e) => {
                r.insert("effort".into(), json!(e));
            }
            None => {
                r.remove("effort");
            }
        }
        if r.is_empty() {
            obj.remove("reasoning");
        }
    } else if let Some(mapped) = default_effort.as_deref().and_then(|e| match_effort(e, &levels)) {
        obj.insert("reasoning".into(), json!({ "effort": mapped }));
    }
    let md = vibe_metadata(&obj);
    obj.insert("metadata".into(), Value::Object(md));
    let stream = obj.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let out = serde_json::to_vec(&Value::Object(obj)).ok()?;
    Some((out, stream))
}

/// /codex 호환 경로의 /responses 본문 준비. Mistral 의 Responses 엔드포인트는
/// 클라이언트가 실행하는 function 툴만 받으므로 내장 툴(web_search·namespace 등)은 빼고,
/// Codex 의 reasoning.effort(xhigh·minimal)는 모델별 허용 집합이 달라 400 이 나므로
/// 모델 기본값을 쓰도록 뺀다. metadata.call_source 는 주입.
#[cfg(test)]
fn codex_prepare_body(body: &[u8]) -> Option<Vec<u8>> {
    codex_prepare_body_with_stream(body).map(|(b, _)| b)
}

/// 클라이언트가 요청한 모델 이름 가운데 claude-* 를 바꿔 넣을 기본 Mistral 모델.
/// haiku 계열(Claude Code 의 보조 작업용)은 더 가벼운 쪽으로.
const DEFAULT_CLAUDE_MODEL: &str = "mistral-large-4-0";
const DEFAULT_CLAUDE_FAST_MODEL: &str = "mistral-medium-latest";
/// Claude Code 등이 thinking 블록의 signature 를 요구해 채워 넣는 더미(base64 "vibe-proxy").
const DUMMY_SIGNATURE: &str = "dmliZS1wcm94eQ==";

/// /claude/v1/messages 요청을 번역한 결과.
struct ClaudeReq {
    /// 업스트림으로 보낼 Mistral chat/completions 본문
    upstream: Vec<u8>,
    stream: bool,
    /// thinking.type=disabled 명시 여부 — true 면 모델 기본 effort 를 덮어쓰지 않는다
    thinking_disabled: bool,
    /// 클라이언트가 요청한 모델 이름 — 응답에 그대로 되돌린다
    model: String,
    /// streaming message_start 용 입력 토큰 추정치(업스트림 usage 가 오면 대체)
    input_tokens: u64,
}

/// claude-* 모델명은 기본 Mistral 모델로 바꾼다. 환경변수 VIBE_PROXY_CLAUDE_MODEL ·
/// VIBE_PROXY_CLAUDE_FAST_MODEL 로 재정의. 그 외 이름(Mistral 모델명)은 그대로 통과.
fn claude_map_model(model: &str) -> String {
    let lower = model.to_ascii_lowercase();
    if !lower.starts_with("claude") {
        return model.to_string();
    }
    let haiku = lower.contains("haiku");
    let env = if haiku { "VIBE_PROXY_CLAUDE_FAST_MODEL" } else { "VIBE_PROXY_CLAUDE_MODEL" };
    std::env::var(env)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| {
            if haiku { DEFAULT_CLAUDE_FAST_MODEL.into() } else { DEFAULT_CLAUDE_MODEL.into() }
        })
}

fn vstr<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

/// 텍스트 블록 배열(system, tool_result.content 등)의 text 를 줄바꿈으로 잇는다.
/// cache_control 같은 부가 필드는 자연히 버려진다.
fn blocks_text(blocks: &[Value]) -> String {
    let mut out = String::new();
    for b in blocks {
        if vstr(b, "type") == Some("text") {
            join_text(&mut out, vstr(b, "text").unwrap_or(""));
        }
    }
    out
}

fn join_text(out: &mut String, t: &str) {
    if t.is_empty() {
        return;
    }
    if !out.is_empty() {
        out.push('\n');
    }
    out.push_str(t);
}

/// Anthropic image 블록 → Mistral 이미지 파트. image_url 은 문자열(Mistral 원형,
/// OpenAI 의 {url:{…}} 도 받아지지만 원형을 쓴다).
fn anthropic_image(b: &Value) -> Option<Value> {
    let src = b.get("source")?;
    let url = match vstr(src, "type")? {
        "base64" => format!("data:{};base64,{}", vstr(src, "media_type")?, vstr(src, "data")?),
        "url" => vstr(src, "url")?.to_string(),
        _ => return None,
    };
    Some(json!({ "type": "image_url", "image_url": url }))
}

/// Anthropic messages[] 한 항목을 OpenAI 형식 메시지(들)로 바꿔 out 에 추가한다.
/// assistant 의 tool_use → tool_calls, user 의 tool_result → role:"tool" 메시지.
/// thinking·redacted_thinking·document 블록은 업스트림이 받지 않으므로 버린다.
fn anthropic_message(m: &Value, out: &mut Vec<Value>) {
    let role = vstr(m, "role").unwrap_or("user");
    let content = match m.get("content") {
        Some(Value::String(s)) => {
            out.push(json!({ "role": role, "content": s }));
            return;
        }
        Some(Value::Array(a)) => a,
        _ => return,
    };
    let mut text = String::new();
    let mut parts: Vec<Value> = Vec::new();
    let mut has_image = false;
    let mut tool_calls: Vec<Value> = Vec::new();
    let mut tool_results: Vec<Value> = Vec::new();
    for b in content {
        let kind = vstr(b, "type").unwrap_or("");
        match (role, kind) {
            ("assistant", "text") => join_text(&mut text, vstr(b, "text").unwrap_or("")),
            ("assistant", "tool_use") => {
                let args = match b.get("input") {
                    Some(Value::String(s)) => s.clone(),
                    Some(other) => other.to_string(),
                    None => "{}".to_string(),
                };
                tool_calls.push(json!({
                    "id": vstr(b, "id").unwrap_or("toolu_0"),
                    "type": "function",
                    "function": { "name": vstr(b, "name").unwrap_or(""), "arguments": args }
                }));
            }
            // user 쪽은 블록 순서를 지킨다(이미지 앞뒤의 텍스트가 바뀌지 않게)
            ("user", "text") => parts.push(json!({ "type": "text", "text": vstr(b, "text").unwrap_or("") })),
            ("user", "image") => {
                if let Some(p) = anthropic_image(b) {
                    parts.push(p);
                    has_image = true;
                }
            }
            ("user", "tool_result") => {
                let c = match b.get("content") {
                    Some(Value::String(s)) => s.clone(),
                    Some(Value::Array(a)) => blocks_text(a),
                    _ => String::new(),
                };
                tool_results.push(json!({
                    "role": "tool",
                    "tool_call_id": vstr(b, "tool_use_id").unwrap_or(""),
                    "content": c
                }));
            }
            _ => {}
        }
    }
    if role == "assistant" {
        let mut m = Map::new();
        m.insert("role".into(), json!("assistant"));
        m.insert("content".into(), Value::String(text));
        if !tool_calls.is_empty() {
            m.insert("tool_calls".into(), Value::Array(tool_calls));
        }
        out.push(Value::Object(m));
    } else {
        // tool 메시지가 먼저 오고, 남은 텍스트·이미지는 user 메시지로 이어진다
        out.extend(tool_results);
        if has_image {
            // 이미지가 섞이면 파트 배열(빈 텍스트 파트는 뺀다), 아니면 문자열
            parts.retain(|p| p["type"] != "text" || p["text"].as_str().map_or(false, |t| !t.is_empty()));
            out.push(json!({ "role": "user", "content": parts }));
        } else {
            let text = blocks_text(&parts);
            if !text.is_empty() {
                out.push(json!({ "role": "user", "content": text }));
            }
        }
    }
}

/// 토큰 추정: 한글·CJK·가나는 글자당 1, 나머지는 4 글자당 1.
/// count_tokens 과 streaming message_start 용 근사치 — 정확한 값은 업스트림 usage 로 대체.
fn estimate_tokens(s: &str) -> u64 {
    let (dense, other) = s.chars().fold((0u64, 0u64), |(d, o), c| {
        if is_dense_script(c) { (d + 1, o) } else { (d, o + 1) }
    });
    dense + (other + 3) / 4
}

fn is_dense_script(c: char) -> bool {
    matches!(c,
        '\u{1100}'..='\u{11FF}'      // 한글 자모
        | '\u{3130}'..='\u{318F}'    // 호환 자모
        | '\u{AC00}'..='\u{D7AF}'    // 한글 완성형
        | '\u{3040}'..='\u{30FF}'    // 가나
        | '\u{3400}'..='\u{9FFF}'    // 한자
        | '\u{F900}'..='\u{FAFF}'    // 한자 호환
        | '\u{20000}'..='\u{2FFFF}'  // 한자 확장
    )
}

/// 요청 전체(system + tools + messages)의 입력 토큰 추정. JSON 을 그대로 세어
/// 실제보다 약간 크게 나온다 — 압축 시점 판단은 과소추정보다 과대추정이 안전하다.
fn estimate_input_tokens(obj: &Map<String, Value>) -> u64 {
    let mut n = 0;
    for key in ["system", "tools"] {
        if let Some(x) = obj.get(key) {
            n += estimate_tokens(&x.to_string());
        }
    }
    if let Some(msgs) = obj.get("messages").and_then(Value::as_array) {
        for m in msgs {
            n += 4 + estimate_tokens(&m.to_string());
        }
    }
    n
}

/// Anthropic Messages 요청 본문 → Mistral chat/completions 본문.
/// 화이트리스트 방식: 아는 필드만 옮기고 나머지(thinking·metadata·betas 등)는 버려서
/// 업스트림 422 를 막는다. Anthropic 요청이 아니면 None.
fn anthropic_to_openai(body: &[u8]) -> Option<ClaudeReq> {
    let v: Value = serde_json::from_slice(body).ok()?;
    let obj = v.as_object()?;
    let requested = vstr(&v, "model").unwrap_or("claude").to_string();
    let stream = v.get("stream").and_then(Value::as_bool).unwrap_or(false);

    let mut up = Map::new();
    up.insert("model".into(), json!(claude_map_model(&requested)));
    for k in ["max_tokens", "temperature", "top_p", "top_k"] {
        if let Some(x) = obj.get(k).filter(|x| x.is_number()) {
            up.insert(k.into(), x.clone());
        }
    }
    // thinking.type=enabled 의 budget_tokens 또는 output_config.effort → reasoning_effort.
    // 모델별 허용 집합은 adapt_router_body_opts 가 캐시로 다시 맞춘다.
    let mut thinking_disabled = false;
    if let Some(t) = obj.get("thinking").and_then(Value::as_object) {
        match t.get("type").and_then(Value::as_str) {
            Some("enabled") => {
                let budget = t.get("budget_tokens").and_then(Value::as_u64).unwrap_or(0);
                up.insert("reasoning_effort".into(), json!(effort_from_budget(budget)));
            }
            Some("disabled") => {
                thinking_disabled = true;
            }
            _ => {}
        }
    }
    if !thinking_disabled && !up.contains_key("reasoning_effort") {
        if let Some(e) = obj
            .get("output_config")
            .and_then(|oc| oc.get("effort"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            up.insert("reasoning_effort".into(), json!(e));
        }
    }
    if let Some(ss) = v.get("stop_sequences").and_then(Value::as_array) {
        let ss: Vec<&str> = ss.iter().filter_map(Value::as_str).collect();
        if !ss.is_empty() {
            up.insert("stop".into(), json!(ss));
        }
    }
    let mut msgs: Vec<Value> = Vec::new();
    if let Some(sys) = obj.get("system") {
        let t = match sys {
            Value::String(s) => s.clone(),
            Value::Array(a) => blocks_text(a),
            _ => String::new(),
        };
        if !t.is_empty() {
            msgs.push(json!({ "role": "system", "content": t }));
        }
    }
    for m in v.get("messages").and_then(Value::as_array)? {
        anthropic_message(m, &mut msgs);
    }
    up.insert("messages".into(), Value::Array(msgs));

    if let Some(tools) = v.get("tools").and_then(Value::as_array).filter(|a| !a.is_empty()) {
        let fns: Vec<Value> = tools
            .iter()
            .filter_map(|t| {
                Some(json!({
                    "type": "function",
                    "function": {
                        "name": vstr(t, "name")?,
                        "description": vstr(t, "description").unwrap_or(""),
                        "parameters": t.get("input_schema").cloned()
                            .unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
                    }
                }))
            })
            .collect();
        if !fns.is_empty() {
            up.insert("tools".into(), Value::Array(fns));
            let tc = v.get("tool_choice");
            let tc = match tc.and_then(|c| vstr(c, "type")) {
                Some("any") => json!("required"),
                Some("none") => json!("none"),
                Some("tool") => json!({ "type": "function", "function": { "name": tc.and_then(|c| vstr(c, "name")).unwrap_or("") } }),
                _ => json!("auto"),
            };
            up.insert("tool_choice".into(), tc);
        }
    }
    if stream {
        up.insert("stream".into(), json!(true));
        // 마지막 청크에 usage 를 싣게 한다 — message_delta 의 토큰 수에 쓴다
        up.insert("stream_options".into(), json!({ "include_usage": true }));
    }
    up.insert("metadata".into(), Value::Object(vibe_metadata(&up)));

    Some(ClaudeReq {
        upstream: serde_json::to_vec(&Value::Object(up)).ok()?,
        stream,
        thinking_disabled,
        model: requested,
        input_tokens: estimate_input_tokens(obj),
    })
}

/// POST …/messages/count_tokens — 업스트림 호출 없이 로컬 추정으로 응답.
fn anthropic_count_tokens(body: &[u8]) -> Vec<u8> {
    let n = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| v.as_object().map(estimate_input_tokens))
        .unwrap_or(0);
    json!({ "input_tokens": n }).to_string().into_bytes()
}

/// Mistral 의 content(문자열 또는 파트 배열)을 (kind, text) 목록으로 평탄화.
/// thinking 파트는 thinking:[{type:"text",text}] 배열, text 파트는 text 문자열.
fn content_parts(c: &Value) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    match c {
        Value::String(s) => {
            if !s.is_empty() {
                out.push(("text", s.clone()));
            }
        }
        Value::Array(parts) => {
            for p in parts {
                match vstr(p, "type") {
                    Some("text") => {
                        if let Some(t) = vstr(p, "text").filter(|t| !t.is_empty()) {
                            out.push(("text", t.to_string()));
                        }
                    }
                    Some("thinking") => match p.get("thinking") {
                        Some(Value::String(t)) if !t.is_empty() => out.push(("thinking", t.clone())),
                        Some(Value::Array(items)) => {
                            let mut s = String::new();
                            for it in items {
                                if let Some(t) = vstr(it, "text") {
                                    s.push_str(t);
                                }
                            }
                            if !s.is_empty() {
                                out.push(("thinking", s));
                            }
                        }
                        _ => {}
                    },
                    _ => {}
                }
            }
        }
        _ => {}
    }
    out
}

/// usage 를 (입력, 출력) 토큰으로. OpenAI(prompt/completion)·Mistral(input/output) 양쪽 이름 다룸.
fn usage_pair(u: Option<&Value>) -> Option<(u64, Option<u64>)> {
    let u = u?.as_object()?;
    let inp = u.get("prompt_tokens").or_else(|| u.get("input_tokens")).and_then(Value::as_u64)?;
    let out = u.get("completion_tokens").or_else(|| u.get("output_tokens")).and_then(Value::as_u64);
    Some((inp, out))
}

/// Anthropic 의 cache_read_input_tokens 값. 업스트림은 프롬프트 캐시로 재사용한
/// 토큰 수를 prompt_tokens_details.cached_tokens 로 알려 준다. 그 밖에 이미
/// Anthropic 형식(cache_read_input_tokens)으로 오는 응답도 있다.
fn usage_cached(u: Option<&Value>) -> u64 {
    let Some(u) = u.and_then(Value::as_object) else { return 0 };
    u.get("prompt_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .or_else(|| u.get("cache_read_input_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

/// OpenAI finish_reason → Anthropic stop_reason. tool_use 블록이 있으면 항상 tool_use.
fn stop_reason(finish: Option<&str>, has_tool: bool) -> &'static str {
    if has_tool {
        return "tool_use";
    }
    match finish {
        Some("length") => "max_tokens",
        Some("content_filter") => "refusal",
        _ => "end_turn",
    }
}

/// 같은 종류의 연속 블록은 하나로 합친다(thinking → text 순서는 유지).
fn push_block(content: &mut Vec<Value>, kind: &str, text: &str) {
    if let Some(last) = content.last_mut() {
        if vstr(last, "type") == Some(kind) {
            let key = if kind == "thinking" { "thinking" } else { "text" };
            if let Some(Value::String(s)) = last.get_mut(key) {
                s.push_str(text);
                return;
            }
        }
    }
    content.push(match kind {
        "thinking" => json!({ "type": "thinking", "thinking": text, "signature": DUMMY_SIGNATURE }),
        _ => json!({ "type": "text", "text": text }),
    });
}

/// Mistral chat/completions 응답 → Anthropic Messages 응답. 파싱이 안 되면 None(원본 통과).
fn openai_to_anthropic(body: &[u8], model: &str) -> Option<Vec<u8>> {
    let v: Value = serde_json::from_slice(body).ok()?;
    let choice = v.get("choices")?.as_array()?.first()?;
    let msg = choice.get("message")?;
    let mut content: Vec<Value> = Vec::new();
    if let Some(rc) = msg.get("reasoning_content").and_then(Value::as_str).filter(|s| !s.is_empty()) {
        push_block(&mut content, "thinking", rc);
    }
    for (kind, text) in content_parts(msg.get("content").unwrap_or(&Value::Null)) {
        push_block(&mut content, kind, &text);
    }
    let mut has_tool = false;
    if let Some(tcs) = msg.get("tool_calls").and_then(Value::as_array) {
        for tc in tcs {
            has_tool = true;
            let f = tc.get("function");
            let input = match f.and_then(|f| f.get("arguments")) {
                Some(Value::String(a)) => serde_json::from_str::<Value>(a).unwrap_or_else(|_| json!({})),
                Some(Value::Object(o)) => Value::Object(o.clone()),
                _ => json!({}),
            };
            content.push(json!({
                "type": "tool_use",
                "id": vstr(tc, "id").unwrap_or("toolu_0"),
                "name": f.and_then(|f| vstr(f, "name")).unwrap_or(""),
                "input": input,
            }));
        }
    }
    let (inp, out) = usage_pair(v.get("usage")).unwrap_or((0, None));
    let cached = usage_cached(v.get("usage"));
    let out_body = json!({
        "id": format!("msg_{}", vstr(&v, "id").unwrap_or("vibeproxy")),
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": content,
        "stop_reason": stop_reason(vstr(choice, "finish_reason"), has_tool),
        "stop_sequence": null,
        "usage": {
            "input_tokens": inp.saturating_sub(cached),
            "output_tokens": out.unwrap_or(0),
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": cached,
        },
    });
    serde_json::to_vec(&out_body).ok()
}

/// Mistral SSE → Anthropic Messages SSE 상태 기계.
/// 들어오는 것: 업스트림 data: 한 줄. 내보내는 것: Anthropic 이벤트(event:/data: 쌍) 바이트.
struct ClaudeStream {
    model: String,
    input_tokens: u64,
    /// 업스트림이 알려 준 캐시 재사용 토큰 수(prompt_tokens_details.cached_tokens)
    cached_tokens: u64,
    started: bool,
    stopped: bool,
    /// 현재 열린 블록: (종류 "text"|"thinking"|"tool", 블록 번호)
    cur: Option<(&'static str, u64)>,
    next_index: u64,
    /// OpenAI tool_calls index → 블록 번호
    tool_blocks: Vec<(u64, u64)>,
    has_tool: bool,
    finish: Option<String>,
    out_tokens: Option<u64>,
    out_chars: usize,
}

impl ClaudeStream {
    fn new(req: &ClaudeReq) -> Self {
        ClaudeStream {
            model: req.model.clone(),
            input_tokens: req.input_tokens,
            cached_tokens: 0,
            started: false,
            stopped: false,
            cur: None,
            next_index: 0,
            tool_blocks: Vec::new(),
            has_tool: false,
            finish: None,
            out_tokens: None,
            out_chars: 0,
        }
    }

    fn event(name: &str, data: Value) -> Vec<u8> {
        format!("event: {}\ndata: {}\n\n", name, data).into_bytes()
    }

    fn start(&mut self, id: &str) -> Vec<u8> {
        self.started = true;
        let id = if id.is_empty() { "vibeproxy" } else { id };
        Self::event(
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": format!("msg_{}", id),
                    "type": "message",
                    "role": "assistant",
                    "model": self.model,
                    "content": [],
                    "stop_reason": null,
                    "stop_sequence": null,
                    "usage": {
                        "input_tokens": self.input_tokens.saturating_sub(self.cached_tokens),
                        "output_tokens": 0,
                        "cache_creation_input_tokens": 0,
                        "cache_read_input_tokens": self.cached_tokens,
                    },
                },
            }),
        )
    }

    /// 종류가 바뀌면 현재 블록을 닫고 새 블록을 연다. 이미 같은 종류면 아무것도 안 함.
    fn switch(&mut self, kind: &'static str) -> Vec<u8> {
        if self.cur.map(|(k, _)| k) == Some(kind) {
            return Vec::new();
        }
        let mut out = self.close();
        let index = self.next_index;
        self.next_index += 1;
        let block = match kind {
            "thinking" => json!({ "type": "thinking", "thinking": "" }),
            _ => json!({ "type": "text", "text": "" }),
        };
        out.extend(Self::event(
            "content_block_start",
            json!({ "type": "content_block_start", "index": index, "content_block": block }),
        ));
        self.cur = Some((kind, index));
        out
    }

    /// 현재 블록을 닫는다(thinking 이면 더미 signature 포함). 열린 것이 없으면 빈 벡터.
    fn close(&mut self) -> Vec<u8> {
        let (kind, index) = match self.cur.take() {
            Some(c) => c,
            None => return Vec::new(),
        };
        let mut out = Vec::new();
        if kind == "thinking" {
            out.extend(Self::event(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": index, "delta": { "type": "signature_delta", "signature": DUMMY_SIGNATURE } }),
            ));
        }
        out.extend(Self::event("content_block_stop", json!({ "type": "content_block_stop", "index": index })));
        out
    }

    /// tool_calls 델타 하나: 첫 등장이면 tool_use 블록을 열고, arguments 조각은 input_json_delta 로.
    fn tool_call(&mut self, tc: &Value) -> Vec<u8> {
        let tc_index = tc.get("index").and_then(Value::as_u64).unwrap_or(0);
        let mut out = Vec::new();
        let block = match self.tool_blocks.iter().find(|(i, _)| *i == tc_index) {
            Some((_, b)) => *b,
            None => {
                out.extend(self.close());
                let b = self.next_index;
                self.next_index += 1;
                self.tool_blocks.push((tc_index, b));
                let id = vstr(tc, "id").filter(|s| !s.is_empty()).unwrap_or("toolu_0");
                out.extend(Self::event(
                    "content_block_start",
                    json!({
                        "type": "content_block_start",
                        "index": b,
                        "content_block": { "type": "tool_use", "id": id, "name": tool_name(tc), "input": {} }
                    }),
                ));
                self.cur = Some(("tool", b));
                self.has_tool = true;
                b
            }
        };
        if let Some(args) = tool_args(tc).filter(|a| !a.is_empty()) {
            self.out_chars += args.len();
            out.extend(Self::event(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": block, "delta": { "type": "input_json_delta", "partial_json": args } }),
            ));
        }
        out
    }

    /// 블록을 닫고 message_delta + message_stop. 한 번만(끝 조각과 [DONE] 양쪽에서 불려도 안전).
    fn finish(&mut self) -> Vec<u8> {
        if self.stopped {
            return Vec::new();
        }
        self.stopped = true;
        let mut out = Vec::new();
        if !self.started {
            out.extend(self.start(""));
        }
        out.extend(self.close());
        let out_tokens = self.out_tokens.unwrap_or((self.out_chars as u64 + 3) / 4);
        out.extend(Self::event(
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": { "stop_reason": stop_reason(self.finish.as_deref(), self.has_tool), "stop_sequence": null },
                "usage": {
                    "input_tokens": self.input_tokens.saturating_sub(self.cached_tokens),
                    "output_tokens": out_tokens,
                    "cache_creation_input_tokens": 0,
                    "cache_read_input_tokens": self.cached_tokens,
                },
            }),
        ));
        out.extend(Self::event("message_stop", json!({ "type": "message_stop" })));
        out
    }
}

fn tool_name(tc: &Value) -> String {
    tc.get("function").and_then(|f| vstr(f, "name")).unwrap_or("").to_string()
}

fn tool_args(tc: &Value) -> Option<String> {
    tc.get("function").and_then(|f| vstr(f, "arguments")).map(str::to_string)
}

impl LineTransform for ClaudeStream {
    fn line(&mut self, line: &[u8]) -> Vec<u8> {
        let s = match std::str::from_utf8(line) {
            Ok(s) if s.starts_with("data:") => s,
            _ => return Vec::new(), // event: 줄·빈 줄·주석은 흘린다
        };
        let payload = s[5..].trim();
        if payload == "[DONE]" {
            return self.finish();
        }
        let v: Value = match serde_json::from_str(payload) {
            Ok(v) => v,
            Err(_) => return Vec::new(),
        };
        if self.stopped {
            return Vec::new();
        }
        let mut out = Vec::new();
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            // 스트림 도중 오류: 열린 블록을 닫고 error 이벤트로 끝낸다
            if !self.started {
                out.extend(self.start(vstr(&v, "id").unwrap_or("")));
            }
            out.extend(self.close());
            let msg = err
                .as_str()
                .map(str::to_string)
                .or_else(|| err.get("message").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| "upstream error".to_string());
            out.extend(Self::event("error", json!({ "type": "error", "error": { "type": "api_error", "message": msg } })));
            self.stopped = true;
            return out;
        }
        if !self.started {
            out.extend(self.start(vstr(&v, "id").unwrap_or("")));
        }
        if let Some((inp, o)) = usage_pair(v.get("usage")) {
            self.input_tokens = inp;
            if o.is_some() {
                self.out_tokens = o;
            }
            self.cached_tokens = usage_cached(v.get("usage"));
        }
        if let Some(choice) = v.get("choices").and_then(Value::as_array).and_then(|a| a.first()) {
            if let Some(delta) = choice.get("delta") {
                if let Some(rc) = delta.get("reasoning_content").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                    out.extend(self.switch("thinking"));
                    let index = self.cur.map(|(_, i)| i).unwrap_or(0);
                    self.out_chars += rc.len();
                    out.extend(Self::event(
                        "content_block_delta",
                        json!({ "type": "content_block_delta", "index": index, "delta": { "type": "thinking_delta", "thinking": rc } }),
                    ));
                }
                if let Some(parts) = delta.get("content").map(content_parts) {
                    for (kind, text) in parts {
                        out.extend(self.switch(kind));
                        let index = self.cur.map(|(_, i)| i).unwrap_or(0);
                        let d = if kind == "thinking" {
                            json!({ "type": "thinking_delta", "thinking": text })
                        } else {
                            json!({ "type": "text_delta", "text": text })
                        };
                        self.out_chars += text.len();
                        out.extend(Self::event("content_block_delta", json!({ "type": "content_block_delta", "index": index, "delta": d })));
                    }
                }
                if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
                    for tc in tcs {
                        out.extend(self.tool_call(tc));
                    }
                }
            }
            if let Some(fr) = vstr(choice, "finish_reason") {
                self.finish = Some(fr.to_string());
            }
        }
        out
    }

    /// 업스트림이 [DONE] 없이 끊겨도 메시지를 정상 종결한다.
    fn end(&mut self) -> Vec<u8> {
        self.finish()
    }
}

/// 업스트림 오류 본문 → Anthropic 오류 형식 {"type":"error","error":{type,message}}.
fn anthropic_error_body(status: u16, body: &[u8]) -> Vec<u8> {
    let msg = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| {
            vstr(&v, "message")
                .map(str::to_string)
                .or_else(|| {
                    v.get("error")
                        .and_then(|e| e.as_str().map(str::to_string).or_else(|| vstr(e, "message").map(str::to_string)))
                })
                .or_else(|| v.get("detail").map(|d| d.to_string()))
        })
        .unwrap_or_else(|| std::str::from_utf8(body).map(str::trim).unwrap_or("").to_string());
    let msg = if msg.is_empty() { format!("upstream returned HTTP {}", status) } else { msg };
    // 긴 오류(pydantic detail 등)는 2000 글자에서 자른다
    let msg: String = msg.chars().take(2000).collect();
    let typ = match status {
        401 => "authentication_error",
        403 => "permission_error",
        404 => "not_found_error",
        413 => "request_too_large",
        429 => "rate_limit_error",
        400 | 422 => "invalid_request_error",
        _ => "api_error",
    };
    json!({ "type": "error", "error": { "type": typ, "message": msg } })
        .to_string()
        .into_bytes()
}

fn is_empty_auth(v: &str) -> bool {
    let t = v.trim();
    t.is_empty() || t.eq_ignore_ascii_case("bearer")
}

fn match_prefix(path_only: &str, prefix: &str) -> bool {
    path_only == prefix
        || (path_only.len() > prefix.len()
            && path_only.starts_with(prefix)
            && path_only.as_bytes()[prefix.len()] == b'/')
}

fn write_bad_gateway(writer: &mut impl Write, claude: bool, msg: &str) {
    let body = if claude {
        anthropic_error_body(502, msg.as_bytes())
    } else {
        json!({ "error": { "type": "upstream_error", "message": msg } })
            .to_string()
            .into_bytes()
    };
    let _ = writer.write_all(
        format!(
            "HTTP/1.1 502 Bad Gateway\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .as_bytes(),
    );
    let _ = writer.write_all(&body);
    let _ = writer.flush();
}

/// 길이가 정해진 응답을 한 번에 쓴다(로컬 응답·변환이 끝난 본문·오류 변환용).
fn write_plain(
    w: &mut impl Write,
    status: u16,
    reason: &str,
    ctype: &str,
    body: &[u8],
    close: bool,
) -> std::io::Result<()> {
    let conn = if close { "connection: close\r\n" } else { "" };
    w.write_all(
        format!(
            "HTTP/1.1 {} {}\r\ncontent-type: {}\r\ncontent-length: {}\r\n{}\r\n",
            status,
            reason,
            ctype,
            body.len(),
            conn
        )
        .as_bytes(),
    )?;
    w.write_all(body)?;
    w.flush()
}

fn forward_one(
    head: &RequestHead,
    body: &[u8],
    upstream: &str,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    let started = std::time::Instant::now();

    // 호환 경로: /openai/v1/... · /claude/v1/... → 업스트림엔 /v1/... 로 보낸다.
    // /openai 는 응답의 content 파트 배열을 표준 문자열로 재구성하고,
    // /claude 는 Anthropic Messages API 를 Mistral chat/completions 로 왕역 번역한다.
    let path_only = head.path.split('?').next().unwrap_or(head.path.as_str());
    let compat = match_prefix(path_only, "/openai");
    let claude = !compat && match_prefix(path_only, "/claude");
    let codex = !compat && !claude && match_prefix(path_only, "/codex");
    let stripped: &str = if compat {
        head.path.strip_prefix("/openai").unwrap_or("")
    } else if claude {
        head.path.strip_prefix("/claude").unwrap_or("")
    } else if codex {
        head.path.strip_prefix("/codex").unwrap_or("")
    } else {
        head.path.as_str()
    };
    let rel_path: String = if stripped.is_empty() {
        "/".to_string()
    } else if stripped.starts_with('?') {
        format!("/{}", stripped)
    } else {
        stripped.to_string()
    };
    let is_probe = header_get(&head.headers, "x-vibe-proxy-probe")
        .map(|v| v.trim() == "1")
        .unwrap_or(false);

    // /claude: Messages 요청을 번역한다. count_tokens 은 업스트림 호출 없이 로컬 추정으로.
    // 번역할 수 없는 본문은 업스트림 422 로 가기 전에 400 으로 돌려준다.
    let claude_req: Option<ClaudeReq> = if claude && head.method == "POST" {
        if path_only.ends_with("/messages/count_tokens") {
            let out = anthropic_count_tokens(body);
            write_plain(writer, 200, "OK", "application/json", &out, head.close_after)?;
            eprintln!(
                "proxy {} {} -> 200 bytes={} claude=1 count_tokens=1 {:?}ms",
                head.method,
                head.path,
                out.len(),
                started.elapsed().as_millis()
            );
            return Ok(());
        }
        if path_only.ends_with("/messages") && !body.is_empty() {
            match anthropic_to_openai(body) {
                Some(mut r) => {
                    // 라우터 접두 제거 + thinking/기본 effort 정규화
                    // (Claude Code 는 reasoning_effort 를 보낼 수 없다)
                    if let Some(b) = adapt_router_body_opts(&r.upstream, r.thinking_disabled) {
                        r.upstream = b;
                    }
                    Some(r)
                }
                None => {
                    let out = anthropic_error_body(
                        400,
                        b"vibe-proxy could not parse the Anthropic Messages request body",
                    );
                    write_plain(writer, 400, "Bad Request", "application/json", &out, head.close_after)?;
                    eprintln!(
                        "proxy {} {} -> 400 bytes={} claude=1 parse_failed=1 {:?}ms",
                        head.method,
                        head.path,
                        out.len(),
                        started.elapsed().as_millis()
                    );
                    return Ok(());
                }
            }
        } else {
            None
        }
    } else {
        None
    };
    let mut rel_path = rel_path;
    if claude_req.is_some() {
        rel_path = "/v1/chat/completions".to_string();
    }

    // 주입: POST + chat/completions + 비어있지 않은 본문
    // (/openai 호환 경로는 역주행 금지 필드 제거도 같이 한다;
    //  /claude 번역본에는 이미 metadata.call_source 가 들어 있다;
    //  /codex 의 /responses 는 내장 툴 제거 + 주입 — Mistral Responses 엔드포인트용)
    let prepared_pair: Option<(Vec<u8>, bool)> = if claude_req.is_none()
        && head.method == "POST"
        && !body.is_empty()
        && (path_only.ends_with("/chat/completions") || (codex && path_only.ends_with("/responses")))
    {
        if codex {
            codex_prepare_body_with_stream(body)
        } else {
            // 프로브 요청(X-Vibe-Proxy-Probe: 1)은 원본 effort 를 그대로 보내 400 검증 응답을 받는다.
            prepare_chat_body(body, compat, !is_probe)
        }
    } else {
        None
    };
    let injected = prepared_pair.is_some() || claude_req.is_some();
    let send_stream = claude_req
        .as_ref()
        .map(|r| r.stream)
        .or_else(|| prepared_pair.as_ref().map(|p| p.1))
        .unwrap_or(false);
    let prepared_vec = prepared_pair.map(|(b, _)| b);
    // metadata 를 넣는 요청만 Vibe CLI 모양(헤더)으로 바꾼다 — 나머지 경로는 그대로 통과
    let vibe_shape = injected;
    let send_body: &[u8] = claude_req
        .as_ref()
        .map(|r| r.upstream.as_slice())
        .unwrap_or_else(|| prepared_vec.as_deref().unwrap_or(body));

    let up_info = match parse_upstream(upstream) {
        Ok(u) => u,
        Err(e) => {
            write_bad_gateway(writer, claude, &format!("invalid upstream: {}", e));
            return Err(e);
        }
    };
    let up_path = if up_info.base_path.is_empty() {
        rel_path
    } else {
        format!("{}{}", up_info.base_path, rel_path)
    };

    let mut req = Vec::with_capacity(1024 + send_body.len());
    req.extend_from_slice(format!("{} {} HTTP/1.1\r\n", head.method, up_path).as_bytes());
    let mut has_auth = false;
    for (k, v) in &head.headers {
        let lower = k.to_ascii_lowercase();
        if HOP_BY_HOP.contains(&lower.as_str()) || lower == "x-vibe-proxy-probe" {
            continue;
        }
        if lower == "authorization" {
            if is_empty_auth(v) {
                continue;
            }
            has_auth = true;
        }
        // Anthropic 전용 헤더는 업스트림에 보내지 않는다(x-api-key 는 아래서 Bearer 로 바꾼다)
        if claude && (lower.starts_with("anthropic-") || lower == "x-api-key") {
            continue;
        }
        // Vibe 경로를 대신 타는 요청은 CLI 와 같은 User-Agent·Accept 를 쓴다(아래서 넣는다)
        if vibe_shape && (lower == "user-agent" || lower == "accept") {
            continue;
        }
        req.extend_from_slice(format!("{}: {}\r\n", k, v).as_bytes());
    }
    if vibe_shape {
        req.extend_from_slice(format!("User-Agent: {}\r\n", vibe_user_agent()).as_bytes());
        req.extend_from_slice(
            format!(
                "Accept: {}\r\n",
                if send_stream { "text/event-stream" } else { "application/json" }
            )
            .as_bytes(),
        );
    }
    // Anthropic SDK 방식의 x-api-key 를 Bearer 로 옮긴다
    if claude && !has_auth {
        if let Some(k) = header_get(&head.headers, "x-api-key")
            .map(str::trim)
            .filter(|k| !k.is_empty())
        {
            req.extend_from_slice(format!("Authorization: Bearer {}\r\n", k).as_bytes());
            has_auth = true;
        }
    }
    let key_injected = if !has_auth {
        match load_key() {
            Some(k) => {
                req.extend_from_slice(format!("Authorization: Bearer {}\r\n", k).as_bytes());
                true
            }
            None => false,
        }
    } else {
        false
    };
    req.extend_from_slice(format!("Host: {}\r\n", up_info.host_header).as_bytes());
    if !send_body.is_empty()
        || matches!(head.method.to_ascii_uppercase().as_str(), "POST" | "PUT" | "PATCH")
    {
        req.extend_from_slice(format!("Content-Length: {}\r\n", send_body.len()).as_bytes());
    }
    req.extend_from_slice(b"Accept-Encoding: identity\r\n");
    req.extend_from_slice(b"Connection: close\r\n");
    req.extend_from_slice(b"\r\n");
    req.extend_from_slice(send_body);

    let mut upstream_stream = match connect_upstream(upstream) {
        Ok(s) => s,
        Err(e) => {
            write_bad_gateway(writer, claude, &format!("upstream connect failed: {}", e));
            eprintln!(
                "proxy {} {} -> 502 error=connect {:?}ms",
                head.method,
                head.path,
                started.elapsed().as_millis()
            );
            return Err(e);
        }
    };
    if let Err(e) = upstream_stream.write_all(&req).and_then(|_| upstream_stream.flush()) {
        write_bad_gateway(writer, claude, &format!("upstream write failed: {}", e));
        eprintln!(
            "proxy {} {} -> 502 error=write {:?}ms",
            head.method,
            head.path,
            started.elapsed().as_millis()
        );
        return Err(e);
    }

    // 응답: 상태줄 + 헤더 → 통과, 본문 → 청크 스트리밍(HTTP/1.0 은 raw)
    let mut ureader = BufReader::with_capacity(16384, upstream_stream);
    let status_line = match read_line_capped(&mut ureader, HEAD_CAP) {
        Ok(l) if !l.is_empty() => l,
        Ok(_) => {
            let e = std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "empty upstream response");
            write_bad_gateway(writer, claude, "empty upstream response");
            eprintln!(
                "proxy {} {} -> 502 error=eof {:?}ms",
                head.method,
                head.path,
                started.elapsed().as_millis()
            );
            return Err(e);
        }
        Err(e) => {
            write_bad_gateway(writer, claude, &format!("upstream read failed: {}", e));
            eprintln!(
                "proxy {} {} -> 502 error=read {:?}ms",
                head.method,
                head.path,
                started.elapsed().as_millis()
            );
            return Err(e);
        }
    };
    let status: u16 = match status_line.split_whitespace().nth(1).and_then(|s| s.parse().ok()) {
        Some(s) => s,
        None => {
            let e = std::io::Error::new(std::io::ErrorKind::InvalidData, "malformed upstream status line");
            write_bad_gateway(writer, claude, "malformed upstream status line");
            return Err(e);
        }
    };
    let reason = status_line
        .trim_end_matches(['\r', '\n'])
        .splitn(3, ' ')
        .nth(2)
        .unwrap_or("");

    let mut uheaders: Vec<(String, String)> = Vec::new();
    let mut total_head = status_line.len();
    loop {
        let hl = read_line_capped(&mut ureader, HEAD_CAP)?;
        if hl.is_empty() {
            break;
        }
        total_head += hl.len();
        if total_head > HEAD_CAP {
            break;
        }
        let hl = hl.trim_end_matches(['\r', '\n']);
        if hl.is_empty() {
            break;
        }
        if let Some((k, v)) = hl.split_once(':') {
            uheaders.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    let ucl = header_get(&uheaders, "content-length").and_then(|v| v.parse::<u64>().ok());
    let uchunked = header_get(&uheaders, "transfer-encoding")
        .map(|v| v.to_ascii_lowercase().contains("chunked"))
        .unwrap_or(false);

    let sse = header_get(&uheaders, "content-type")
        .map(|v| v.to_ascii_lowercase().contains("text/event-stream"))
        .unwrap_or(false);

    let no_body = head.method.eq_ignore_ascii_case("HEAD")
        || (100..200).contains(&status)
        || status == 204
        || status == 304;
    if no_body {
        let mut out = format!("HTTP/1.1 {} {}\r\n", status, reason);
        for (k, v) in &uheaders {
            let lower = k.to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "transfer-encoding" | "connection" | "keep-alive" | "content-encoding"
            ) {
                continue;
            }
            out.push_str(&format!("{}: {}\r\n", k, v));
        }
        if head.close_after {
            out.push_str("Connection: close\r\n");
        }
        out.push_str("\r\n");
        writer.write_all(out.as_bytes())?;
        writer.flush()?;
        eprintln!(
            "proxy {} {} -> {} bytes=0 injected={} key={} compat={} claude={} codex={} {:?}ms",
            head.method,
            head.path,
            status,
            injected as u8,
            key_injected as u8,
            compat as u8,
            claude as u8,
            codex as u8,
            started.elapsed().as_millis()
        );
        return Ok(());
    }

    // /claude 오류: Anthropic 오류 형식으로 바꿔 길이가 정해진 본문으로 돌려준다
    if claude && status >= 400 {
        let raw = read_body_full(&mut ureader, ucl, uchunked)?;
        let out = anthropic_error_body(status, &raw);
        write_plain(writer, status, reason, "application/json", &out, head.close_after)?;
        eprintln!(
            "proxy {} {} -> {} bytes={} injected={} key={} compat=0 claude=1 codex=0 {:?}ms",
            head.method,
            head.path,
            status,
            out.len(),
            injected as u8,
            key_injected as u8,
            started.elapsed().as_millis()
        );
        return Ok(());
    }

    let chunked_out = !head.http_10;
    let mut out = format!("HTTP/1.1 {} {}\r\n", status, reason);
    for (k, v) in &uheaders {
        let lower = k.to_ascii_lowercase();
        if RESP_DROP.contains(&lower.as_str()) {
            continue;
        }
        out.push_str(&format!("{}: {}\r\n", k, v));
    }
    if head.close_after {
        out.push_str("Connection: close\r\n");
    }
    if chunked_out {
        out.push_str("Transfer-Encoding: chunked\r\n");
    }
    out.push_str("\r\n");
    writer.write_all(out.as_bytes())?;

    let mut total: u64 = 0;
    let mut buf = vec![0u8; 16384];
    if compat {
        total = compat_relay_framed(
            &mut ureader,
            ucl,
            uchunked,
            sse,
            writer,
            &mut OpenaiTransform,
            chunked_out,
        )?;
    } else if let Some(cr) = claude_req {
        if cr.stream {
            total = compat_relay_framed(
                &mut ureader,
                ucl,
                uchunked,
                true,
                writer,
                &mut ClaudeStream::new(&cr),
                chunked_out,
            )?;
        } else {
            let raw = read_body_full(&mut ureader, ucl, uchunked)?;
            let out = openai_to_anthropic(&raw, &cr.model).unwrap_or(raw);
            write_framed(writer, &out, chunked_out)?;
            total = out.len() as u64;
        }
    } else if let Some(cl) = ucl {
        let mut left = cl;
        while left > 0 {
            let want = buf.len().min(left as usize);
            let n = ureader.read(&mut buf[..want])?;
            if n == 0 {
                break;
            }
            write_framed(writer, &buf[..n], chunked_out)?;
            total += n as u64;
            left -= n as u64;
        }
    } else if uchunked {
        total = stream_chunked(&mut ureader, None, false, |slice| {
            write_framed(writer, slice, chunked_out)
        })?;
    } else {
        loop {
            let n = ureader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            write_framed(writer, &buf[..n], chunked_out)?;
            total += n as u64;
        }
    }
    if chunked_out {
        writer.write_all(b"0\r\n\r\n")?;
    }
    writer.flush()?;

    eprintln!(
        "proxy {} {} -> {} bytes={} injected={} key={} compat={} claude={} codex={} {:?}ms",
        head.method,
        head.path,
        status,
        total,
        injected as u8,
        key_injected as u8,
        compat as u8,
        claude as u8,
        codex as u8,
        started.elapsed().as_millis()
    );
    Ok(())
}

fn write_chunk(w: &mut impl Write, data: &[u8]) -> std::io::Result<()> {
    // 빈 청크는 청크 본문의 끝("0\r\n\r\n")이므로 절대 쓰지 않는다
    if data.is_empty() {
        return Ok(());
    }
    w.write_all(format!("{:x}\r\n", data.len()).as_bytes())?;
    w.write_all(data)?;
    w.write_all(b"\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn anthropic(body: &str) -> ClaudeReq {
        anthropic_to_openai(body.as_bytes()).expect("translates")
    }

    fn upstream(body: &str) -> Value {
        serde_json::from_slice(&anthropic(body).upstream).unwrap()
    }

    fn events(out: &[u8]) -> Vec<String> {
        String::from_utf8(out.to_vec())
            .unwrap()
            .split("\n\n")
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect()
    }

    fn event_names(out: &[u8]) -> Vec<String> {
        events(out)
            .iter()
            .filter_map(|e| e.lines().next().and_then(|l| l.strip_prefix("event: ")).map(str::to_string))
            .collect()
    }

    fn data_of(out: &[u8]) -> Vec<Value> {
        events(out)
            .iter()
            .filter_map(|e| e.lines().find(|l| l.starts_with("data: ")).map(|l| l[6..].to_string()))
            .filter_map(|d| serde_json::from_str(&d).ok())
            .collect()
    }

    fn sse(v: Value) -> Vec<u8> {
        format!("data: {}\n\n", v).into_bytes()
    }

    fn chunk(delta: Value, finish: Option<&str>) -> Vec<u8> {
        sse(json!({
            "id": "abc", "object": "chat.completion.chunk", "created": 1, "model": "mistral-large-4-0",
            "choices": [{ "index": 0, "delta": delta, "finish_reason": finish }]
        }))
    }

    /// 청크 인코딩을 풀어 본문 바이트만 돌려준다(끝 청크가 없으면 None).
    fn dechunk(mut raw: &[u8]) -> Option<Vec<u8>> {
        let mut body = Vec::new();
        loop {
            let nl = raw.windows(2).position(|w| w == b"\r\n")?;
            let size = usize::from_str_radix(std::str::from_utf8(&raw[..nl]).ok()?, 16).ok()?;
            raw = &raw[nl + 2..];
            if size == 0 {
                return Some(body);
            }
            body.extend_from_slice(&raw[..size]);
            raw = &raw[size + 2..];
        }
    }

    // ---- 요청 번역 ---------------------------------------------------------

    #[test]
    fn claude_request_basic_fields_and_model_mapping() {
        let r = anthropic(r#"{"model":"claude-sonnet-4-5-20250929","max_tokens":1024,"system":"Be terse.",
            "temperature":0.7,"top_k":5,"stop_sequences":["END","STOP"],"stream":true,
            "thinking":{"type":"enabled","budget_tokens":2048},"metadata":{"user_id":"u1"},
            "messages":[{"role":"user","content":"hi"}]}"#);
        assert!(r.stream);
        assert_eq!(r.model, "claude-sonnet-4-5-20250929");
        let up = serde_json::from_slice::<Value>(&r.upstream).unwrap();
        assert_eq!(up["model"], "mistral-large-4-0");
        assert_eq!(up["max_tokens"], 1024);
        assert_eq!(up["temperature"], 0.7);
        assert_eq!(up["top_k"], 5);
        assert_eq!(up["stop"], json!(["END", "STOP"]));
        assert_eq!(up["stream"], true);
        assert_eq!(up["stream_options"], json!({"include_usage": true}));
        assert_eq!(up["metadata"]["call_source"], "vibe_code");
        assert_eq!(up["metadata"]["client_name"], "vibe_client"); // Vibe CLI 와 같은 모양(나머지 필드는 vibe_metadata 테스트에서)
        // 화이트리스트 밖(thinking·metadata.user_id)은 버린다
        assert!(up.get("thinking").is_none());
        assert!(up.get("stream_options").is_some());
        assert_eq!(up["messages"], json!([
            {"role": "system", "content": "Be terse."},
            {"role": "user", "content": "hi"}
        ]));
    }

    #[test]
    fn claude_model_passthrough_and_fast_model() {
        assert_eq!(claude_map_model("mistral-medium-latest"), "mistral-medium-latest");
        assert_eq!(claude_map_model("claude-3-5-haiku-20241022"), DEFAULT_CLAUDE_FAST_MODEL);
        assert_eq!(claude_map_model("claude-opus-4-1"), DEFAULT_CLAUDE_MODEL);
        assert_eq!(upstream(r#"{"model":"claude-3-5-haiku-latest","max_tokens":1,"messages":[{"role":"user","content":"x"}]}"#)["model"], DEFAULT_CLAUDE_FAST_MODEL);
    }

    #[test]
    fn claude_tool_round_trip() {
        let up = upstream(r#"{"model":"claude-sonnet-4-5","max_tokens":10,
            "tools":[{"name":"get_weather","description":"w","input_schema":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]},"cache_control":{"type":"ephemeral"}},{"name":"no_schema"}],
            "tool_choice":{"type":"any"},
            "messages":[
              {"role":"user","content":[{"type":"text","text":"weather in Paris?"}]},
              {"role":"assistant","content":[{"type":"thinking","thinking":"...","signature":"sig"},{"type":"text","text":"Let me check."},{"type":"tool_use","id":"toolu_01A","name":"get_weather","input":{"city":"Paris"}}]},
              {"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_01A","content":[{"type":"text","text":"18C"}]},{"type":"text","text":"<system-reminder>x</system-reminder>","cache_control":{"type":"ephemeral"}}]}
            ]}"#);
        assert_eq!(up["tool_choice"], "required");
        assert_eq!(up["tools"], json!([
            {"type":"function","function":{"name":"get_weather","description":"w","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}},
            {"type":"function","function":{"name":"no_schema","description":"","parameters":{"type":"object","properties":{}}}}
        ]));
        assert_eq!(up["messages"], json!([
            {"role":"user","content":"weather in Paris?"},
            {"role":"assistant","content":"Let me check.","tool_calls":[{"id":"toolu_01A","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},
            {"role":"tool","tool_call_id":"toolu_01A","content":"18C"},
            {"role":"user","content":"<system-reminder>x</system-reminder>"}
        ]));
    }

    #[test]
    fn claude_tool_choice_variants_and_images() {
        let up = |tc: &str| upstream(&format!(r#"{{"model":"claude-sonnet-4-5","max_tokens":1,"tools":[{{"name":"a"}}],"tool_choice":{},"messages":[{{"role":"user","content":"x"}}]}}"#, tc))["tool_choice"].clone();
        assert_eq!(up(r#"{"type":"auto"}"#), "auto");
        assert_eq!(up(r#"{"type":"none"}"#), "none");
        assert_eq!(up(r#"{"type":"tool","name":"a"}"#), json!({"type":"function","function":{"name":"a"}}));
        assert_eq!(up(r#"{"type":"tool"}"#), json!({"type":"function","function":{"name":""}}));

        let up = upstream(r#"{"model":"claude-sonnet-4-5","max_tokens":1,"messages":[{"role":"user","content":[
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"AAAA"}},
            {"type":"text","text":"what is this?"},
            {"type":"image","source":{"type":"url","url":"https://x/y.png"}},
            {"type":"document","source":{"type":"base64","data":"zz"}}
        ]}]}"#);
        assert_eq!(up["messages"][0]["content"], json!([
            {"type":"image_url","image_url":"data:image/png;base64,AAAA"},
            {"type":"text","text":"what is this?"},
            {"type":"image_url","image_url":"https://x/y.png"}
        ]));
    }

    #[test]
    fn claude_request_rejects_non_anthropic_bodies() {
        assert!(anthropic_to_openai(b"not json").is_none());
        assert!(anthropic_to_openai(b"[1,2]").is_none());
        assert!(anthropic_to_openai(br#"{"model":"x"}"#).is_none()); // messages 없음
    }

    #[test]
    fn claude_count_tokens_is_local_and_monotonic() {
        let small = anthropic_count_tokens(br#"{"model":"claude","messages":[{"role":"user","content":"hi"}]}"#);
        let big = anthropic_count_tokens(br#"{"model":"claude","system":"s","tools":[{"name":"t"}],"messages":[{"role":"user","content":"hello world, this is longer"}]}"#);
        let s: Value = serde_json::from_slice(&small).unwrap();
        let b: Value = serde_json::from_slice(&big).unwrap();
        assert!(s["input_tokens"].as_u64().unwrap() > 0);
        assert!(b["input_tokens"].as_u64().unwrap() > s["input_tokens"].as_u64().unwrap());
        assert_eq!(anthropic_count_tokens(b"garbage"), br#"{"input_tokens":0}"#);
        // 한글은 글자당 1 로 센다 — 4 글자당 1 보다 크다
        assert!(estimate_tokens("가나다라") > (4 + 3) / 4);
    }

    // ---- 응답 번역 ---------------------------------------------------------

    #[test]
    fn claude_non_stream_text_and_thinking() {
        let out = openai_to_anthropic(
            br#"{"id":"dbc4","model":"mistral-large-4-0","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","tool_calls":null,
                "content":[{"type":"thinking","thinking":[{"type":"text","text":"I should "},{"type":"text","text":"greet."}],"closed":true},{"type":"text","text":"Hi "},{"type":"text","text":"there!"}]}}],
                "usage":{"prompt_tokens":22,"completion_tokens":9}}"#,
            "claude-sonnet-4-5",
        )
        .unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["id"], "msg_dbc4");
        assert_eq!(v["type"], "message");
        assert_eq!(v["role"], "assistant");
        assert_eq!(v["model"], "claude-sonnet-4-5");
        assert_eq!(v["stop_reason"], "end_turn");
        assert!(v["stop_sequence"].is_null());
        assert_eq!(v["content"], json!([
            {"type":"thinking","thinking":"I should greet.","signature":DUMMY_SIGNATURE},
            {"type":"text","text":"Hi there!"}
        ]));
        assert_eq!(v["usage"], json!({"input_tokens":22,"output_tokens":9,"cache_creation_input_tokens":0,"cache_read_input_tokens":0}));
    }

    #[test]
    fn claude_usage_reports_upstream_prompt_cache() {
        // 업스트림이 캐시로 재사용한 토큰을 알려 주면 그대로 노출하고,
        // input_tokens 는 캐시분을 뺀 새 토큰만 센다(Anthropic 의미론).
        let out = openai_to_anthropic(
            br#"{"id":"d1","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],
                "usage":{"prompt_tokens":1000,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":768}}}"#,
            "claude",
        )
        .unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["usage"]["cache_read_input_tokens"], 768);
        assert_eq!(v["usage"]["input_tokens"], 232);
        assert_eq!(v["usage"]["cache_creation_input_tokens"], 0);

        // 캐시 정보가 없는 응답은 0 으로 남고 입력은 그대로다.
        let out = openai_to_anthropic(
            br#"{"id":"d2","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],
                "usage":{"prompt_tokens":40,"completion_tokens":2}}"#,
            "claude",
        )
        .unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["usage"]["cache_read_input_tokens"], 0);
        assert_eq!(v["usage"]["input_tokens"], 40);
    }

    #[test]
    fn claude_non_stream_tool_use() {
        let out = openai_to_anthropic(
            br#"{"id":"db3d","choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","content":"","tool_calls":[
                {"id":"H1BcMfSFN","type":"function","function":{"name":"get_weather","arguments":"{\"city\": \"Paris\"}"},"index":0},
                {"id":"Z","type":"function","function":{"name":"bad","arguments":"not json"},"index":1}]}}],
                "usage":{"prompt_tokens":86,"completion_tokens":12}}"#,
            "claude",
        )
        .unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["stop_reason"], "tool_use");
        assert_eq!(v["content"], json!([
            {"type":"tool_use","id":"H1BcMfSFN","name":"get_weather","input":{"city":"Paris"}},
            {"type":"tool_use","id":"Z","name":"bad","input":{}}
        ]));
        assert_eq!(v["usage"]["input_tokens"], 86);
    }

    #[test]
    fn claude_non_stream_stop_reasons_and_string_content() {
        let mk = |fr: &str| {
            openai_to_anthropic(
                format!(r#"{{"id":"x","choices":[{{"index":0,"finish_reason":{},"message":{{"role":"assistant","content":"ok"}}}}]}}"#, fr).as_bytes(),
                "m",
            )
            .unwrap()
        };
        let parse = |b: Vec<u8>| serde_json::from_slice::<Value>(&b).unwrap();
        assert_eq!(parse(mk("\"stop\""))["stop_reason"], "end_turn");
        assert_eq!(parse(mk("\"length\""))["stop_reason"], "max_tokens");
        assert_eq!(parse(mk("\"content_filter\""))["stop_reason"], "refusal");
        assert_eq!(parse(mk("null"))["stop_reason"], "end_turn");
        assert_eq!(parse(mk("\"tool_calls\""))["stop_reason"], "end_turn"); // tool_use 블록이 없으면
        assert_eq!(parse(mk("\"stop\""))["content"], json!([{"type":"text","text":"ok"}]));
        assert!(openai_to_anthropic(b"garbage", "m").is_none());
    }

    // ---- 스트리밍 ---------------------------------------------------------

    fn stream_req() -> ClaudeReq {
        anthropic(r#"{"model":"claude-sonnet-4-5","max_tokens":50,"stream":true,"messages":[{"role":"user","content":"Say hi in 3 words."}]}"#)
    }

    /// 릴레이와 똑같이 한 줄씩(빈 줄 포함) 먹인다.
    fn run(st: &mut ClaudeStream, lines: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        for l in lines {
            for line in l.split_inclusive(|&b| b == b'\n') {
                out.extend(st.line(line));
            }
        }
        out.extend(st.end());
        out
    }

    /// 실제 릴레이 경로: 청크 인코딩된 응답을 클라이언트 소켷에서 풀어 본다.
    /// 빈 청크가 한 번이라도 쓰이면 본문이 거기서 끊긴다 — 회귀 방지.
    #[test]
    fn claude_relay_writes_a_complete_chunked_body() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let cr = anthropic(r#"{"model":"claude-sonnet-4-5","max_tokens":50,"stream":true,"messages":[{"role":"user","content":"hi"}]}"#);
        let mut raw = Vec::new();
        raw.extend(chunk(json!({"role":"assistant","content":""}), None));
        raw.extend(chunk(json!({"content":[{"type":"thinking","thinking":[{"type":"text","text":"think"}]}]}), None));
        raw.extend(chunk(json!({"tool_calls":[{"index":0,"id":"A","type":"function","function":{"name":"a","arguments":"{}"}}]}), Some("tool_calls")));
        raw.extend(b"data: [DONE]\n\n");
        let raw_len = raw.len();
        let mut reader = Cursor::new(raw);
        let mut writer = server.try_clone().unwrap();
        drop(server);
        // forward_one 과 같은 순서: 릴레이 → 끝 청크
        let total = std::thread::spawn(move || {
            let n = compat_relay(&mut reader, None, false, true, &mut writer, &mut ClaudeStream::new(&cr)).unwrap();
            writer.write_all(b"0\r\n\r\n").unwrap();
            writer.flush().unwrap();
            n
        })
        .join()
        .unwrap();
        let mut got = Vec::new();
        client.read_to_end(&mut got).unwrap();
        let body = dechunk(&got).expect("complete chunked body");
        assert_eq!(total as usize, raw_len);
        assert_eq!(
            event_names(&body),
            [
                "message_start",
                "content_block_start", "content_block_delta", "content_block_delta", "content_block_stop",
                "content_block_start", "content_block_delta", "content_block_stop",
                "message_delta", "message_stop"
            ]
        );
        let d = data_of(&body);
        assert_eq!(d[2]["delta"], json!({"type":"thinking_delta","thinking":"think"}));
        assert_eq!(d[5]["content_block"], json!({"type":"tool_use","id":"A","name":"a","input":{}}));
        assert_eq!(d[6]["delta"], json!({"type":"input_json_delta","partial_json":"{}"}));
        assert_eq!(d[8]["delta"]["stop_reason"], "tool_use");
    }

    #[test]
    fn write_chunk_never_emits_a_terminator_for_empty_data() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        write_chunk(&mut server, b"").unwrap();
        write_chunk(&mut server, b"x").unwrap();
        drop(server);
        let mut got = Vec::new();
        client.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"1\r\nx\r\n");
    }

    #[test]
    fn claude_stream_plain_text() {
        let mut st = ClaudeStream::new(&stream_req());
        let out = run(
            &mut st,
            &[
                chunk(json!({"role":"assistant","content":""}), None),
                chunk(json!({"content":"Hi"}), None),
                chunk(json!({"content":" there"}), None),
                chunk(json!({"content":"!"}), Some("stop")),
                b"data: [DONE]\n".to_vec(),
                b"data: [DONE]\n".to_vec(), // 끝이 두 번 불려도 안전
            ],
        );
        assert_eq!(
            event_names(&out),
            ["message_start", "content_block_start", "content_block_delta", "content_block_delta", "content_block_delta", "content_block_stop", "message_delta", "message_stop"]
        );
        let d = data_of(&out);
        assert_eq!(d[0]["message"]["model"], "claude-sonnet-4-5");
        assert!(d[0]["message"]["usage"]["input_tokens"].as_u64().unwrap() > 0);
        assert_eq!(d[1]["content_block"], json!({"type":"text","text":""}));
        assert_eq!(d[2]["delta"], json!({"type":"text_delta","text":"Hi"}));
        assert_eq!(d[6]["delta"]["stop_reason"], "end_turn");
        assert!(d[6]["usage"]["output_tokens"].as_u64().unwrap() >= 1);
        assert_eq!(d[7], json!({"type":"message_stop"}));
        // 이벤트 형식: event: 줄 + data: 줄 + 빈 줄
        assert!(events(&out)[0].starts_with("event: message_start\ndata: {"));
    }

    #[test]
    fn claude_stream_usage_replaces_estimate() {
        let mut st = ClaudeStream::new(&stream_req());
        let last = sse(json!({"id":"abc","choices":[{"index":0,"delta":{"content":"!"},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":22,"total_tokens":26,"completion_tokens":4}}));
        let out = run(&mut st, &[chunk(json!({"content":"Hi"}), None), last, b"data: [DONE]\n".to_vec()]);
        let d = data_of(&out);
        let md = d.iter().find(|e| e["type"] == "message_delta").unwrap();
        assert_eq!(md["usage"]["input_tokens"], 22);
        assert_eq!(md["usage"]["output_tokens"], 4);
    }

    #[test]
    fn claude_stream_thinking_then_tool_call() {
        let mut st = ClaudeStream::new(&stream_req());
        let out = run(
            &mut st,
            &[
                chunk(json!({"role":"assistant","content":""}), None),
                chunk(json!({"content":[{"type":"thinking","thinking":[{"type":"text","text":"The user is asking"}],"closed":true}]}), None),
                chunk(json!({"content":[{"type":"thinking","thinking":[{"type":"text","text":" for the weather."}]}]}), None),
                chunk(json!({"content":[{"type":"text","text":"Checking."}]}), None),
                chunk(json!({"tool_calls":[{"id":"vbqzhNaEM","type":"function","function":{"name":"get_weather","arguments":"{\"city\": \"Paris\"}"},"index":0}]}), Some("tool_calls")),
                b"data: [DONE]\n".to_vec(),
            ],
        );
        let d = data_of(&out);
        assert_eq!(event_names(&out), [
            "message_start",
            "content_block_start", "content_block_delta", "content_block_delta", "content_block_delta", "content_block_stop", // thinking
            "content_block_start", "content_block_delta", "content_block_stop",                                                   // text
            "content_block_start", "content_block_delta", "content_block_stop",                                                   // tool_use
            "message_delta", "message_stop",
        ]);
        assert_eq!(d[1]["index"], 0);
        assert_eq!(d[1]["content_block"], json!({"type":"thinking","thinking":""}));
        assert_eq!(d[2]["delta"], json!({"type":"thinking_delta","thinking":"The user is asking"}));
        assert_eq!(d[4]["delta"]["type"], "signature_delta");
        assert_eq!(d[6]["index"], 1);
        assert_eq!(d[7]["delta"], json!({"type":"text_delta","text":"Checking."}));
        assert_eq!(d[9]["index"], 2);
        assert_eq!(d[9]["content_block"], json!({"type":"tool_use","id":"vbqzhNaEM","name":"get_weather","input":{}}));
        assert_eq!(d[10]["delta"], json!({"type":"input_json_delta","partial_json":"{\"city\": \"Paris\"}"}));
        assert_eq!(d[12]["delta"]["stop_reason"], "tool_use");
        assert_eq!(d.len(), 14);
    }

    #[test]
    fn claude_stream_incremental_tool_call_and_two_tools() {
        let mut st = ClaudeStream::new(&stream_req());
        let out = run(
            &mut st,
            &[
                chunk(json!({"tool_calls":[{"index":0,"id":"A","type":"function","function":{"name":"a","arguments":""}}]}), None),
                chunk(json!({"tool_calls":[{"index":0,"function":{"arguments":"{\"x\":"}}]}), None),
                chunk(json!({"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}), None),
                chunk(json!({"tool_calls":[{"index":1,"id":"B","type":"function","function":{"name":"b","arguments":"{}"}}]}), Some("tool_calls")),
                b"data: [DONE]\n".to_vec(),
            ],
        );
        let d = data_of(&out);
        let starts: Vec<&Value> = d.iter().filter(|e| e["type"] == "content_block_start").collect();
        assert_eq!(starts.len(), 2);
        assert_eq!(starts[0]["content_block"]["name"], "a");
        assert_eq!(starts[1]["content_block"]["name"], "b");
        let json_deltas: Vec<&Value> = d.iter().filter(|e| e["delta"]["type"] == "input_json_delta").collect();
        assert_eq!(json_deltas.iter().map(|e| e["delta"]["partial_json"].as_str().unwrap()).collect::<String>(), "{\"x\":1}{}");
        let md = d.iter().find(|e| e["type"] == "message_delta").unwrap();
        assert_eq!(md["delta"]["stop_reason"], "tool_use");
    }

    #[test]
    fn claude_stream_finishes_without_done_and_ignores_noise() {
        let mut st = ClaudeStream::new(&stream_req());
        let mut out = Vec::new();
        out.extend(st.line(b": keep-alive\n"));
        out.extend(st.line(b"event: ping\n"));
        out.extend(st.line(b"\n"));
        out.extend(st.line(b"data: not json\n"));
        out.extend(st.line(&chunk(json!({"content":"ok"}), Some("length"))));
        out.extend(st.end());
        assert_eq!(event_names(&out), ["message_start", "content_block_start", "content_block_delta", "content_block_stop", "message_delta", "message_stop"]);
        assert_eq!(data_of(&out)[4]["delta"]["stop_reason"], "max_tokens");
        assert!(st.end().is_empty());
    }

    #[test]
    fn claude_stream_mid_stream_error() {
        let mut st = ClaudeStream::new(&stream_req());
        let out = run(&mut st, &[chunk(json!({"content":"partial"}), None), sse(json!({"error":{"message":"boom","type":"api_error"}})), b"data: [DONE]\n".to_vec()]);
        let names = event_names(&out);
        assert_eq!(names.last().unwrap(), "error");
        assert!(names.contains(&"content_block_stop".to_string()));
        assert!(!names.contains(&"message_stop".to_string()));
    }

    #[test]
    fn claude_openai_route_is_unchanged() {
        // /openai 변환기는 여전히 파트 배열을 문자열로 평탄화한다
        let mut t = OpenaiTransform;
        let out = t.line(b"data: {\"choices\":[{\"delta\":{\"content\":[{\"type\":\"text\",\"text\":\"Hi\"}]}}]}\n");
        assert_eq!(String::from_utf8(out).unwrap(), "data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n");
        assert!(t.end().is_empty());
    }

    // ---- 오류 ---------------------------------------------------------------

    #[test]
    fn claude_error_body_mapping() {
        let parse = |b: Vec<u8>| serde_json::from_slice::<Value>(&b).unwrap();
        let e = parse(anthropic_error_body(401, br#"{"message":"Unauthorized","type":"unauthorized"}"#));
        assert_eq!(e, json!({"type":"error","error":{"type":"authentication_error","message":"Unauthorized"}}));
        let e = parse(anthropic_error_body(422, br#"{"detail":[{"type":"extra_forbidden","loc":["body","x"]}]}"#));
        assert_eq!(e["error"]["type"], "invalid_request_error");
        assert!(e["error"]["message"].as_str().unwrap().contains("extra_forbidden"));
        let e = parse(anthropic_error_body(429, br#"{"error":"rate limited"}"#));
        assert_eq!(e["error"]["type"], "rate_limit_error");
        assert_eq!(e["error"]["message"], "rate limited");
        let e = parse(anthropic_error_body(500, b"<html>oops</html>"));
        assert_eq!(e["error"]["type"], "api_error");
        assert_eq!(e["error"]["message"], "<html>oops</html>");
        let e = parse(anthropic_error_body(404, b""));
        assert_eq!(e["error"]["type"], "not_found_error");
        assert_eq!(e["error"]["message"], "upstream returned HTTP 404");
        let e = parse(anthropic_error_body(403, b"\xff\xfe"));
        assert_eq!(e["error"]["type"], "permission_error");
        assert_eq!(e["error"]["message"], "upstream returned HTTP 403");
        // 긴 메시지는 글자 경계에서 잘린다(한글 3바이트)
        let long = "가".repeat(3000);
        let e = parse(anthropic_error_body(400, format!("{{\"message\":\"{}\"}}", long).as_bytes()));
        assert_eq!(e["error"]["message"].as_str().unwrap().chars().count(), 2000);
    }

    // ---- 라우터(OmniRoute·9router) 호환 -------------------------------------

    #[test]
    fn router_request_fields_survive_the_openai_route() {
        // 라우터가 보내는 OpenAI 필드: prompt_cache_key, stream_options, metadata
        let req = json!({
            "model": "mistral-large-4-0",
            "messages": [{ "role": "user", "content": "hi" }],
            "prompt_cache_key": "conv-42",
            "stream": true,
            "stream_options": { "include_usage": true },
            "metadata": { "router": "omniroute" }
        });
        let out = compat_prepare_body(req.to_string().as_bytes()).expect("prepares");
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["prompt_cache_key"], "conv-42");
        assert_eq!(v["stream_options"]["include_usage"], true);
        assert_eq!(v["metadata"]["call_source"], "vibe_code");
        assert_eq!(v["metadata"]["router"], "omniroute");
    }

    #[test]
    fn router_usage_and_cache_survive_the_openai_route() {
        // Mistral 은 prompt_tokens 에 캐시 토큰을 포함하고 cached_tokens 로 알려 준다
        let body = json!({
            "choices": [{ "index": 0, "message": { "content": [{ "type": "text", "text": "ok" }] }, "finish_reason": "stop" }],
            "usage": { "prompt_tokens": 1029, "completion_tokens": 30, "prompt_tokens_details": { "cached_tokens": 1024 } }
        });
        let out = transform_json_body(body.to_string().as_bytes()).expect("transforms");
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["choices"][0]["message"]["content"], "ok");
        assert_eq!(v["usage"]["prompt_tokens"], 1029);
        assert_eq!(v["usage"]["prompt_tokens_details"]["cached_tokens"], 1024);

        // SSE 마지막 usage 청크(choices 가 비어 있다)도 그대로 지나간다
        let line = format!(
            "data: {}\n",
            json!({
                "choices": [],
                "usage": { "prompt_tokens": 1029, "completion_tokens": 30, "prompt_tokens_details": { "cached_tokens": 1024 } }
            })
        );
        let out = transform_sse_line(line.as_bytes());
        let text = String::from_utf8(out).unwrap();
        let payload = text.trim_start_matches("data: ").trim();
        let v: Value = serde_json::from_str(payload).unwrap();
        assert_eq!(v["usage"]["prompt_tokens_details"]["cached_tokens"], 1024);
        assert_eq!(v["usage"]["prompt_tokens"], 1029);
    }

    #[test]
    fn claude_thinking_becomes_reasoning_effort() {
        let up = upstream(r#"{"model":"claude-sonnet-4-5","max_tokens":10,"thinking":{"type":"enabled","budget_tokens":8000},"messages":[{"role":"user","content":"hi"}]}"#);
        assert_eq!(up["reasoning_effort"], "medium");
        // 경계값 4096 은 low
        let up = upstream(r#"{"model":"claude-sonnet-4-5","max_tokens":10,"thinking":{"type":"enabled","budget_tokens":4096},"messages":[{"role":"user","content":"hi"}]}"#);
        assert_eq!(up["reasoning_effort"], "low");
        // output_config.effort 지원
        let up = upstream(r#"{"model":"claude-sonnet-4-5","max_tokens":10,"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}"#);
        assert_eq!(up["reasoning_effort"], "high");
        // disabled 는 effort 를 보내지 않는다
        let req = anthropic(r#"{"model":"claude-sonnet-4-5","max_tokens":10,"thinking":{"type":"disabled"},"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}"#);
        assert!(req.thinking_disabled);
        let up: Value = serde_json::from_slice(&req.upstream).unwrap();
        assert!(up.get("reasoning_effort").is_none());
    }

    #[test]
    fn compat_prep_normalizes_developer_role_and_strips_extra_fields() {
        let req = json!({
            "model": "mistral-large-4-0",
            "messages": [
                { "role": "developer", "content": "sys", "annotations": [] },
                { "role": "assistant", "content": "ok", "refusal": null, "audio": {}, "model_id": "m", "reasoning_content": "r" }
            ],
            "service_tier": "auto",
            "verbosity": "low",
            "prediction": {},
            "modalities": ["text"],
            "audio": {},
            "max_completion_tokens": null
        });
        let out = compat_prepare_body(req.to_string().as_bytes()).unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["messages"][0]["role"], "system");
        assert!(v["messages"][0].get("annotations").is_none());
        assert!(v["messages"][1].get("refusal").is_none());
        assert!(v["messages"][1].get("audio").is_none());
        assert!(v["messages"][1].get("model_id").is_none());
        assert!(v["messages"][1].get("reasoning_content").is_none());
        for k in ["service_tier", "verbosity", "prediction", "modalities", "audio", "max_tokens", "max_completion_tokens"] {
            assert!(v.get(k).is_none(), "{} should be absent", k);
        }
    }

    #[test]
    fn claude_empty_tools_and_reasoning_content_translation() {
        // 이름 없는 tool 만 있으면 tools/tool_choice 를 아예 넣지 않는다
        let up = upstream(r#"{"model":"claude","max_tokens":10,"tools":[{"description":"broken"}],"tool_choice":{"type":"any"},"messages":[{"role":"user","content":"hi"}]}"#);
        assert!(up.get("tools").is_none());
        assert!(up.get("tool_choice").is_none());

        // 비스트림 reasoning_content + object 형 arguments
        let out = openai_to_anthropic(
            br#"{"id":"rc1","choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","reasoning_content":"pondering","content":"answer","tool_calls":[{"id":"t1","type":"function","function":{"name":"fn1","arguments":{"k":1}}}]}}],"usage":{"prompt_tokens":10,"completion_tokens":5}}"#,
            "claude",
        )
        .unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["content"][0], json!({"type":"thinking","thinking":"pondering","signature":DUMMY_SIGNATURE}));
        assert_eq!(v["content"][1], json!({"type":"text","text":"answer"}));
        assert_eq!(v["content"][2], json!({"type":"tool_use","id":"t1","name":"fn1","input":{"k":1}}));

        // 스트림 reasoning_content 델타
        let mut st = ClaudeStream::new(&stream_req());
        let out = run(&mut st, &[
            chunk(json!({"reasoning_content":"step 1"}), None),
            chunk(json!({"content":"done"}), Some("stop")),
            b"data: [DONE]\n".to_vec(),
        ]);
        let d = data_of(&out);
        assert_eq!(d[2]["delta"], json!({"type":"thinking_delta","thinking":"step 1"}));
        assert_eq!(d[6]["delta"], json!({"type":"text_delta","text":"done"}));

        // 문자열 thinking 파트 평탄화
        let body = json!({"choices":[{"index":0,"message":{"content":[{"type":"thinking","thinking":"plain think"},{"type":"text","text":"hi"}]}}]});
        let flat: Value = serde_json::from_slice(&transform_json_body(body.to_string().as_bytes()).unwrap()).unwrap();
        assert_eq!(flat["choices"][0]["message"]["reasoning_content"], "plain think");
        assert_eq!(flat["choices"][0]["message"]["content"], "hi");
    }

    #[test]
    fn http_chunked_upstream_parse_and_auth_helpers() {
        let raw = b"5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: 1\r\n\r\n";
        let mut cur = Cursor::new(&raw[..]);
        assert_eq!(read_chunked_body(&mut cur, 1024).unwrap(), b"hello world");

        let mut small = Cursor::new(&raw[..]);
        assert!(read_chunked_body(&mut small, 8).is_err());

        let mut bad = Cursor::new(&b"zzzz\r\nhi\r\n0\r\n\r\n"[..]);
        assert!(read_chunked_body(&mut bad, 1024).is_err());

        let u1 = parse_upstream("http://[::1]:8788/api/v1/").unwrap();
        assert_eq!((u1.scheme.as_str(), u1.tcp_host.as_str(), u1.port, u1.host_header.as_str(), u1.base_path.as_str()), ("http", "::1", 8788, "[::1]:8788", "/api/v1"));
        let u2 = parse_upstream("https://[::1]").unwrap();
        assert_eq!((u2.scheme.as_str(), u2.tcp_host.as_str(), u2.port, u2.base_path.as_str()), ("https", "::1", 443, ""));
        let u3 = parse_upstream("https://api.mistral.ai").unwrap();
        assert_eq!((u3.tcp_host.as_str(), u3.port), ("api.mistral.ai", 443));

        assert!(is_empty_auth(""));
        assert!(is_empty_auth("   "));
        assert!(is_empty_auth("Bearer"));
        assert!(is_empty_auth("bearer  "));
        assert!(!is_empty_auth("Bearer sk-123"));
        assert!(!match_prefix("/openai-foo/v1", "/openai"));
        assert!(match_prefix("/openai/v1/models", "/openai"));
        assert!(match_prefix("/openai", "/openai"));
    }

    #[test]
    fn proxy_loopback_chunked_head_probe_and_502() {
        // 가짜 업스트림 서버: 받은 요청 줄/헤더/본문을 기록해 검증한다
        let up_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        let up_url = format!("http://127.0.0.1:{}", up_addr.port());
        let seen = Arc::new(std::sync::Mutex::new(Vec::<(String, Vec<(String, String)>, Vec<u8>)>::new()));
        let seen_srv = Arc::clone(&seen);
        std::thread::spawn(move || {
            for s in up_listener.incoming().flatten() {
                let mut br = BufReader::new(s);
                let head = match read_head(&mut br) {
                    Ok(Some(h)) => h,
                    _ => continue,
                };
                let mut req_body = vec![0u8; head.content_length as usize];
                if head.content_length > 0 {
                    let _ = br.read_exact(&mut req_body);
                }
                let path = head.path.clone();
                let method = head.method.clone();
                seen_srv.lock().unwrap().push((format!("{} {}", method, path), head.headers, req_body));
                let mut w = br.into_inner();
                if method == "HEAD" {
                    let _ = w.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 42\r\nconnection: close\r\n\r\n");
                } else {
                    let resp = br#"{"choices":[{"index":0,"message":{"content":[{"type":"text","text":"ok"}]},"finish_reason":"stop"}]}"#;
                    let _ = w.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", resp.len()).as_bytes());
                    let _ = w.write_all(resp);
                }
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let up_for_proxy = up_url.clone();
        std::thread::spawn(move || {
            for s in proxy_listener.incoming().flatten() {
                let u = up_for_proxy.clone();
                std::thread::spawn(move || handle_connection(s, &u));
            }
        });

        // 1. Chunked POST + X-Vibe-Proxy-Probe: 1 (스트립되어야 함)
        {
            let mut c = TcpStream::connect(proxy_addr).unwrap();
            let json_body = br#"{"model":"mistral-large-4-0","reasoning_effort":"xhigh","messages":[{"role":"user","content":"hi"}]}"#;
            let req = format!(
                "POST /openai/v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer k1\r\nX-Vibe-Proxy-Probe: 1\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
                json_body.len(),
                std::str::from_utf8(json_body).unwrap()
            );
            c.write_all(req.as_bytes()).unwrap();
            let mut resp = String::new();
            c.read_to_string(&mut resp).unwrap();
            assert!(resp.starts_with("HTTP/1.1 200 OK"), "{}", resp);
            assert!(resp.contains("\"content\":\"ok\""), "{}", resp);
        }

        // 2. HEAD 요청은 Transfer-Encoding: chunked 없이 Content-Length 를 유지해야 함
        {
            let mut c = TcpStream::connect(proxy_addr).unwrap();
            c.write_all(b"HEAD /v1/models HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer k1\r\nConnection: close\r\n\r\n").unwrap();
            let mut resp = String::new();
            c.read_to_string(&mut resp).unwrap();
            assert!(resp.starts_with("HTTP/1.1 200 OK"), "{}", resp);
            assert!(resp.to_ascii_lowercase().contains("content-length: 42"), "{}", resp);
            assert!(!resp.to_ascii_lowercase().contains("transfer-encoding: chunked"), "{}", resp);
        }

        let recorded = seen.lock().unwrap();
        assert_eq!(recorded[0].0, "POST /v1/chat/completions");
        assert!(!recorded[0].1.iter().any(|(k, _)| k.eq_ignore_ascii_case("x-vibe-proxy-probe")));
        let up_v: Value = serde_json::from_slice(&recorded[0].2).unwrap();
        assert_eq!(up_v["reasoning_effort"], "xhigh");
        assert_eq!(up_v["metadata"]["call_source"], "vibe_code");
        assert_eq!(recorded[1].0, "HEAD /v1/models");

        // 3. 닫힌 업스트림 포트는 502 Bad Gateway 반환
        let dead = TcpListener::bind("127.0.0.1:0").unwrap();
        let dead_port = dead.local_addr().unwrap().port();
        drop(dead);
        let p2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let p2_addr = p2.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((s, _)) = p2.accept() {
                handle_connection(s, &format!("http://127.0.0.1:{}", dead_port));
            }
        });
        let mut c = TcpStream::connect(p2_addr).unwrap();
        let body = br#"{"model":"claude","messages":[{"role":"user","content":"hi"}]}"#;
        let req = format!(
            "POST /claude/v1/messages HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer k1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        c.write_all(req.as_bytes()).unwrap();
        c.write_all(body).unwrap();
        let mut resp = String::new();
        c.read_to_string(&mut resp).unwrap();
        assert!(resp.starts_with("HTTP/1.1 502 Bad Gateway"), "{}", resp);
        assert!(resp.contains("\"type\":\"error\""), "{}", resp);
    }
}

#[cfg(test)]
mod provider_tests {
    use super::*;

    fn tmp_home(tag: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let d = std::env::temp_dir().join(format!("vibe-proxy-test-{}-{}-{}", tag, std::process::id(), nanos));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// XDG_CONFIG_HOME 을 홈 아래로 고정한다(opencode·goose 경로가 이것을 본다). 직렬화.
    fn with_xdg<T>(home: &Path, f: impl FnOnce() -> T) -> T {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        std::env::set_var("XDG_CONFIG_HOME", home.join(".config"));
        let r = f();
        std::env::remove_var("XDG_CONFIG_HOME");
        r
    }

    /// 테스트용 모델 정보: effort 집합 none/low/high, 컨텍스트·비전 있음.
    fn info(id: &str) -> ModelInfo {
        ModelInfo {
            id: id.to_string(),
            name: id.to_string(),
            context: Some(1048576),
            vision: true,
            reasoning: vec!["none".into(), "low".into(), "high".into()],
            probed: true,
            effort: None,
        }
    }

    fn ocj_raw(home: &Path) -> String {
        std::fs::read_to_string(opencode_config(home)).unwrap()
    }

    fn setup<'a>(model: &'a ModelInfo, base: &'a str, key: Option<&'a str>, level: Option<&'a str>) -> Setup<'a> {
        Setup { model, level, base, key }
    }

    #[test]
    fn models_are_filtered_and_ranked() {
        let body = br#"{"data":[{"id":"voxtral-small-latest","capabilities":{"completion_chat":true}},{"id":"mistral-small-latest","capabilities":{"completion_chat":true},"max_context_length":200000},
            {"id":"mistral-embed","capabilities":{"completion_chat":false}},{"id":"weird-name","capabilities":{"completion_chat":false}},
            {"id":"mistral-medium-latest","capabilities":{"completion_chat":true,"vision":true},"name":"Mistral Medium"},
            {"id":"mistral-large-4-0","capabilities":{"completion_chat":true}},{"id":"codestral-latest","capabilities":{"completion_chat":true}},
            {"id":"zai-glm-5-3","capabilities":{"completion_chat":true}},{"id":"mistral-small-latest","capabilities":{"completion_chat":true}}]}"#;
        let m = parse_model_info(body);
        assert_eq!(
            m.iter().map(|x| x.id.as_str()).collect::<Vec<_>>(),
            ["mistral-large-4-0", "mistral-medium-latest", "mistral-small-latest", "codestral-latest", "zai-glm-5-3"]
        );
        assert_eq!((m[1].name.as_str(), m[1].context, m[1].vision), ("Mistral Medium", None, true));
        assert_eq!(m[2].context, Some(200000));
        assert!(m.iter().all(|x| !x.probed && x.reasoning.is_empty()));
        assert!(parse_model_info(b"garbage").is_empty());
    }

    #[test]
    fn efforts_are_parsed_from_probe_messages() {
        assert_eq!(parse_efforts("reasoning_effort xhigh is not supported for this model, supported values: [<ReasoningEffort.high: 'high'>, <ReasoningEffort.low: 'low'>, <ReasoningEffort.none: 'none'>]", "xhigh"), ["none", "low", "high"]);
        assert_eq!(parse_efforts("reasoning_effort='xhigh' is not supported for this model. Must be one of (<ReasoningEffort.none: 'none'>, <ReasoningEffort.high: 'high'>)", "xhigh"), ["none", "high"]);
        assert_eq!(parse_efforts("reasoning_effort 'xhigh' is not supported for this model; supported values: ['low', 'high', 'max']", "xhigh"), ["low", "high", "max"]);
        // max 를 물었을 때는 xhigh 도 지원 값이다 — 요청값 max 만 뺀다
        assert_eq!(parse_efforts("reasoning_effort 'max' is not supported; supported values: ['low', 'high', 'xhigh']", "max"), ["low", "high", "xhigh"]);
        assert!(parse_efforts("reasoning_effort is not enabled for this model", "xhigh").is_empty());
        assert!(parse_efforts("Input should be 'none', 'minimal', 'low', 'medium', 'high', 'xhigh' or 'max'", "xhigh").len() == 6); // 전체 enum(필터 없이)도 정규 순서
    }

    #[test]
    fn effort_matching() {
        let levels: Vec<String> = ["none", "low", "high"].iter().map(|s| s.to_string()).collect();
        assert_eq!(match_effort("high", &levels).as_deref(), Some("high"));
        assert_eq!(match_effort("xhigh", &levels).as_deref(), Some("high")); // 가장 가까운 아래
        assert_eq!(match_effort("max", &levels).as_deref(), Some("high"));
        assert_eq!(match_effort("medium", &levels).as_deref(), Some("low"));
        assert_eq!(match_effort("minimal", &levels).as_deref(), Some("none"));
        let glm: Vec<String> = ["low", "high", "max"].iter().map(|s| s.to_string()).collect();
        assert_eq!(match_effort("xhigh", &glm).as_deref(), Some("high")); // 요청을 넘지 않는 가장 가까운 아래
        assert_eq!(match_effort("none", &glm).as_deref(), Some("low")); // 낮은 게 없으면 지원 집합의 최소
        assert_eq!(match_effort("high", &Vec::new()), None); // 집합을 모르면 빼게 한다
    }

    #[test]
    fn level_maps_for_pi_and_dsh() {
        let levels: Vec<String> = ["none", "high"].iter().map(|s| s.to_string()).collect();
        assert_eq!(pi_thinking_level_map(&levels), json!({"off":"none","minimal":null,"low":null,"medium":null,"high":"high"}));
        let glm: Vec<String> = ["low", "max"].iter().map(|s| s.to_string()).collect();
        assert_eq!(pi_thinking_level_map(&glm), json!({"off":null,"minimal":null,"low":"low","medium":null,"high":null}));
        assert!(dsh_reasoning_efforts(&levels).contains("'off': null
              high: high
"));
        assert!(!dsh_reasoning_efforts(&levels).contains("none:"));
    }

    #[test]
    fn router_prefix_and_effort_are_normalized() {
        let known = |m: &str| m == "mistral-large-4-0";
        assert_eq!(bare_model("vibe/mistral-large-4-0", known), "mistral-large-4-0");
        assert_eq!(bare_model("a/b/mistral-large-4-0", known), "mistral-large-4-0");
        assert_eq!(bare_model("mistral-large-4-0", known), "mistral-large-4-0");
        assert_eq!(bare_model("vibe/unknown", known), "vibe/unknown");

        let mut m = info("mistral-large-4-0");
        m.reasoning = vec!["low".into(), "medium".into(), "high".into()];
        let obj = |body: Value| serde_json::from_value::<Map<String, Value>>(body).unwrap();

        // 라우터가 보낸 값이 지원하지 않는 값이면 가장 가까운 아래로
        let mut o = obj(json!({"model":"m","reasoning_effort":"xhigh"}));
        apply_effort(&mut o, Some(&m));
        assert_eq!(o["reasoning_effort"].as_str(), Some("high"));

        // 지원하면 그대로
        let mut o = obj(json!({"model":"m","reasoning_effort":"low"}));
        apply_effort(&mut o, Some(&m));
        assert_eq!(o["reasoning_effort"].as_str(), Some("low"));

        // 없으면 provider 로 고른 기본값
        m.effort = Some("medium".into());
        let mut o = obj(json!({"model":"m"}));
        apply_effort(&mut o, Some(&m));
        assert_eq!(o["reasoning_effort"].as_str(), Some("medium"));

        // 고른 기본값이 지원 집합 밖이면(예: max) 가까운 아래로 — 요청값과 같은 규칙
        m.effort = Some("max".into());
        let mut o = obj(json!({"model":"m"}));
        apply_effort(&mut o, Some(&m));
        assert_eq!(o["reasoning_effort"].as_str(), Some("high"));

        // 프로브 전(지원 집합 모름)에는 손대지 않는다
        let mut unknown = info("m");
        unknown.reasoning.clear();
        unknown.probed = false;
        let mut o = obj(json!({"reasoning_effort":"xhigh"}));
        apply_effort(&mut o, Some(&unknown));
        assert_eq!(o["reasoning_effort"].as_str(), Some("xhigh"));

        // 추론이 없다고 프로브된 모델에서는 뺀다
        unknown.probed = true;
        apply_effort(&mut o, Some(&unknown));
        assert!(o.get("reasoning_effort").is_none());

        assert_eq!(effort_from_budget(2048), "low");
        assert_eq!(effort_from_budget(8000), "medium");
        assert_eq!(effort_from_budget(31999), "high");
        assert_eq!(effort_from_budget(63999), "max");
    }

    #[test]
    fn toml_top_and_table() {
        let text = "# head\nmodel = \"gpt-5.5\"\nservice_tier = \"fast\"\n\n[projects.\"/x\"]\ntrust_level = \"trusted\"\n\n[mcp_servers.a]\ncmd = \"x\"\n";
        let out = toml_set_top(&toml_set_top(text, "model", "\"mistral-large-4-0\""), "model_provider", "\"vibe-proxy\"");
        let out = toml_set_table(&out, "model_providers.vibe-proxy", "name = \"vibe-proxy\"\nwire_api = \"responses\"\n");
        assert_eq!(toml_get_top(&out, "model").as_deref(), Some("mistral-large-4-0"));
        assert_eq!(toml_get_top(&out, "model_provider").as_deref(), Some("vibe-proxy"));
        assert_eq!(toml_get_top(&out, "service_tier").as_deref(), Some("fast"));
        assert!(out.contains("[projects.\"/x\"]\ntrust_level = \"trusted\"\n\n[mcp_servers.a]\ncmd = \"x\"\n\n[model_providers.vibe-proxy]\nname = \"vibe-proxy\"\nwire_api = \"responses\"\n"));
        // 주석 줄은 key 로 착각하지 않는다, model_provider 는 model 과 다르다, 테이블은 통째로 교체
        let commented = "# model = \"old\"\nmodel_provider = \"openai\"\n";
        let out = toml_set_top(commented, "model", "\"m\"");
        assert!(out.starts_with("# model = \"old\"\nmodel_provider = \"openai\"\nmodel = \"m\"\n"));
        let out = toml_set_table(&out, "model_providers.vibe-proxy", "base_url = \"http://x\"\n");
        let out = toml_set_table(&out, "model_providers.vibe-proxy", "base_url = \"http://y\"\n");
        assert_eq!(out.matches("[model_providers.vibe-proxy]").count(), 1);
        assert!(out.contains("base_url = \"http://y\""));
        assert_eq!(toml_set_top("", "model", "\"m\""), "model = \"m\"\n");
    }

    #[test]
    fn yaml_top_and_nested() {
        let text = "GOOSE_PROVIDER: anthropic\nGOOSE_MODE: auto\nanthropic:\n  ANTHROPIC_API_KEY: old\n";
        let out = yaml_set_top(&yaml_set_top(text, "GOOSE_PROVIDER", "openai"), "GOOSE_MODEL", "mistral-large-4-0");
        let out = yaml_set_nested(&yaml_set_nested(&out, "openai", "OPENAI_HOST", "http://127.0.0.1:8788/openai", true), "openai", "OPENAI_API_KEY", "k:1", true);
        assert_eq!(yaml_get_top(&out, "GOOSE_PROVIDER").as_deref(), Some("openai"));
        assert_eq!(yaml_get_top(&out, "GOOSE_MODEL").as_deref(), Some("mistral-large-4-0"));
        assert_eq!(yaml_get_top(&out, "GOOSE_MODE").as_deref(), Some("auto"));
        assert_eq!(yaml_get_nested(&out, "openai", "OPENAI_HOST").as_deref(), Some("http://127.0.0.1:8788/openai"));
        assert_eq!(yaml_get_nested(&out, "openai", "OPENAI_API_KEY").as_deref(), Some("k:1"));
        assert_eq!(yaml_get_nested(&out, "anthropic", "ANTHROPIC_API_KEY").as_deref(), Some("old"));
        assert!(out.contains("OPENAI_HOST: \"http://127.0.0.1:8788/openai\"")); // ':' 가 있어 quoting
        assert!(out.contains("OPENAI_API_KEY: \"k:1\""));
        // 없는 부모 + create=false 는 건드리지 않는다
        assert_eq!(yaml_set_nested("a: 1\n", "model", "x", "y", false), "a: 1\n");
        let h = yaml_set_nested("# hermes\nmodel:\n  default: gpt-4o\n  provider: openai\n", "model", "default", "mistral-small-latest", true);
        let h = yaml_set_nested(&h, "model", "provider", "custom", true);
        let h = yaml_set_nested(&h, "model", "api_key", "k", true);
        assert_eq!(h, "# hermes\nmodel:\n  default: mistral-small-latest\n  provider: custom\n  api_key: k\n");
        assert_eq!(yaml_get_nested(&h, "model", "default").as_deref(), Some("mistral-small-latest"));
    }

    #[test]
    fn jsonc_set_preserves_comments_and_trailing_commas() {
        let text = "{\n  // top\n  \"$schema\": \"x\",\n  \"model\": \"zai/glm\",\n  \"mode\": { \"build\": { \"a\": 1, }, },\n  \"provider\": {\n    \"zai\": { \"models\": {}, },  /* keep */\n  },\n  \"last\": true,\n}\n";
        let entry = "{\n    \"npm\": \"@ai-sdk/openai-compatible\",\n    \"options\": {}\n  }";
        let out = jsonc_set(text, &["provider", "vibe-proxy"], entry).unwrap();
        let out = jsonc_set(&out, &["model"], "\"vibe-proxy/mistral-large-4-0\"").unwrap();
        assert_eq!(jsonc_get_string(&out, &["model"]).as_deref(), Some("vibe-proxy/mistral-large-4-0"));
        assert_eq!(jsonc_get_string(&out, &["$schema"]).as_deref(), Some("x"));
        assert!(out.contains("// top") && out.contains("/* keep */") && out.contains("\"a\": 1, }"));
        assert!(out.contains("\"provider\": {\n    \"vibe-proxy\": {") && out.contains("\"zai\": { \"models\": {}, },"));
        assert!(out.contains("\"last\": true"));
        // 이미 있으면 교체, 주변은 그대로
        let again = jsonc_set(&out, &["provider", "vibe-proxy"], "{\"replaced\": true}").unwrap();
        assert_eq!(again.matches("\"vibe-proxy\"").count(), 1);
        assert!(again.contains("\"vibe-proxy\": {\"replaced\": true}"));
        // 중간 객체가 없으면 만들고, 객체가 아닌 중간은 거부한다
        let fresh = jsonc_set("{\n  \"a\": 1\n}\n", &["provider", "vibe-proxy"], "{}").unwrap();
        assert!(fresh.contains("\"provider\": {\n    \"vibe-proxy\": {},") && fresh.contains("\"a\": 1"));
        assert!(jsonc_set("{\"model\": 3}", &["model", "x"], "1").is_none());
        assert!(jsonc_set("[1]", &["model"], "1").is_none());
    }

    #[test]
    fn dsh_patch_inserts_then_replaces() {
        let text = "- id: llm-pi-ai\n  name: '@deepseek-ai/dsh-llm-pi-ai'\n  config:\n    providers:\n      zai:\n        apiKeyEnv: ZAI\n        models:\n          - id: glm\n- id: agent-default-model\n  name: '@deepseek-ai/dsh-agent-default-model'\n  config:\n    provider: zai\n    model: glm\n- id: other\n  config:\n    x: 1\n";
        let block = "      vibe-proxy:\n        api: openai-completions\n        baseURL: http://127.0.0.1:8788/openai/v1\n";
        let out = dsh_patch(text, block, "mistral-large-4-0", None).unwrap();
        assert!(out.starts_with("- id: llm-pi-ai\n  name: '@deepseek-ai/dsh-llm-pi-ai'\n  config:\n    providers:\n      vibe-proxy:\n        api: openai-completions\n        baseURL: http://127.0.0.1:8788/openai/v1\n      zai:\n        apiKeyEnv: ZAI\n        models:\n          - id: glm\n- id: agent-default-model"));
        assert!(out.contains("    provider: vibe-proxy\n    model: mistral-large-4-0\n- id: other\n  config:\n    x: 1\n"));
        // 다시 적용: 블록은 하나, 모델만 바뀐다
        let out2 = dsh_patch(&out, block, "mistral-medium-latest", None).unwrap();
        assert_eq!(out2.matches("      vibe-proxy:").count(), 1);
        assert!(out2.contains("    provider: vibe-proxy\n    model: mistral-medium-latest\n"));
        assert!(out2.contains("      zai:\n        apiKeyEnv: ZAI"));
        // 구조가 다르면 None(건드리지 않음)
        assert!(dsh_patch("- id: other\n", block, "m", None).is_none());
    }

    fn backups(home: &Path) -> usize {
        walk(home).into_iter().filter(|p| p.to_string_lossy().contains(".bak-vibe-proxy-")).count()
    }

    fn walk(dir: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() { out.extend(walk(&p)); } else { out.push(p); }
            }
        }
        out
    }

    /// 모든 에이전트: 기존 설정(사용자 것과 같은 모양) 위에 적용 → 상태 인식 → 재적용은 백업 없음.
    #[test]
    fn apply_every_agent_round_trips_and_preserves_existing_config() {
        let home = tmp_home("all");
        let base = "http://127.0.0.1:8788";
        let model = "mistral-large-4-0";
        with_xdg(&home, || {
            std::fs::create_dir_all(home.join(".claude")).unwrap();
            std::fs::write(claude_settings(&home), "{\n  \"env\": {\n    \"ANTHROPIC_AUTH_TOKEN\": \"zai\",\n    \"ANTHROPIC_BASE_URL\": \"https://api.z.ai/api/anthropic\"\n  },\n  \"permissions\": {\"allow\": [\"WebSearch\"]},\n  \"model\": \"opus\"\n}\n").unwrap();
            std::fs::create_dir_all(home.join(".codex")).unwrap();
            std::fs::write(codex_config(&home), "# head\nmodel = \"gpt-5.5\"\n\n[projects.\"/x\"]\ntrust_level = \"trusted\"\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "opencode")).unwrap();
            std::fs::write(opencode_config(&home), "{\n  // c\n  \"model\": \"zai/glm\",\n  \"provider\": {\n    \"zai\": { \"models\": {}, },\n  },\n}\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "pi")).unwrap();
            std::fs::write(pi_models(&home), "{\"providers\": {\"nanogpt\": {\"baseUrl\": \"https://n\", \"models\": []}}}\n").unwrap();
            std::fs::write(pi_settings(&home), "{\"theme\": \"dark\"}\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "goose")).unwrap();
            std::fs::write(goose_config(&home), "GOOSE_PROVIDER: anthropic\nanthropic:\n  ANTHROPIC_API_KEY: old\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "hermes")).unwrap();
            std::fs::write(hermes_config(&home), "model:\n  default: gpt-4o\n  provider: openai\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "openclaw")).unwrap();
            std::fs::write(openclaw_config(&home), "{\"gateway\": {\"port\": 18789}, \"agents\": {\"defaults\": {\"model\": {\"primary\": \"zai/glm-5\"}, \"models\": {\"zai/glm-5\": {}}}}}\n").unwrap();
            std::fs::create_dir_all(home.join(".dsh/profiles/web")).unwrap();
            std::fs::write(home.join(".dsh/profiles/web/cordis.patch.yml"), "- id: llm-pi-ai\n  config:\n    providers:\n      zai:\n        apiKeyEnv: ZAI\n- id: agent-default-model\n  config:\n    provider: zai\n").unwrap();
            std::fs::create_dir_all(home.join(".dsh/profiles/node_modules")).unwrap(); // 패치 없는 프로파일은 무시

            for (id, name, _) in AGENTS {
                assert!(agent_installed(&home, id), "{} not detected", id);
                assert_eq!(agent_status(&home, id, base), None, "{} should start unset", id);
                let written = apply_agent(&home, id, &setup(&info(model), base, Some("k:1"), None)).unwrap_or_else(|e| panic!("{}: {}", name, e));
                assert!(!written.is_empty());
                // 카탈로그 파일(vibe-proxy 가 통째로 만드는 파생물)은 새 파일이라 백업이 없다
                assert!(
                    written.iter().filter(|w| w.path != codex_catalog_path(&home)).all(|w| w.backup.is_some()),
                    "{}: existing files get a backup",
                    name
                );
                assert_eq!(agent_status(&home, id, base).as_deref(), Some(model), "{} status", name);
            }
            let n = backups(&home);
            assert!(n >= 9, "backups: {}", n);
            // 다시 적용: 내용이 같아 백업이 늘지 않는다
            for (id, _, _) in AGENTS {
                let written = apply_agent(&home, id, &setup(&info(model), base, Some("k:1"), None)).unwrap();
                assert!(written.iter().all(|w| w.backup.is_none()), "{} idempotent", id);
            }
            assert_eq!(backups(&home), n);

            // 기존 내용 보존 확인
            let c: Value = serde_json::from_slice(&std::fs::read(claude_settings(&home)).unwrap()).unwrap();
            assert_eq!(c["permissions"]["allow"][0], "WebSearch");
            assert_eq!(c["env"]["ANTHROPIC_AUTH_TOKEN"], "k:1"); // z.ai 토큰이 우선되지 않게 바꿔치움
            assert_eq!(c["env"]["ANTHROPIC_API_KEY"], "k:1");
            assert_eq!(c["env"]["ANTHROPIC_BASE_URL"], "http://127.0.0.1:8788/claude");
            assert_eq!(c["model"], model);
            let codex = std::fs::read_to_string(codex_config(&home)).unwrap();
            assert!(codex.starts_with("# head\nmodel = \"mistral-large-4-0\"\n\nmodel_provider = \"vibe-proxy\""));
            // 카탈로그(번들이 있을 때만): model_catalog_json 이 그 파일을 가리키고 피커에 모델이 뜬다
            if codex_catalog_path(&home).exists() {
                assert!(codex.contains(&format!("model_catalog_json = \"{}\"", codex_catalog_path(&home).display())));
                let cat: Value = serde_json::from_slice(&std::fs::read(codex_catalog_path(&home)).unwrap()).unwrap();
                let slugs = |v: &Value| v["models"].as_array().unwrap().iter().filter_map(|m| m.get("slug").and_then(Value::as_str).map(str::to_string)).collect::<Vec<_>>();
                let all = slugs(&cat);
                assert!(all.contains(&"mistral-large-4-0".to_string()));
                assert!(all.iter().any(|s| s.starts_with("gpt")), "bundled entries kept: {:?}", &all);
            } else {
                assert!(!codex.contains("model_catalog_json"));
            }
            assert!(codex.contains("[projects.\"/x\"]"));
            assert!(codex.contains("[model_providers.vibe-proxy]\nname = \"vibe-proxy (Mistral Vibe)\"\nbase_url = \"http://127.0.0.1:8788/codex/v1\"\nwire_api = \"responses\"\n"));
            let oc = std::fs::read_to_string(opencode_config(&home)).unwrap();
            assert!(oc.contains("// c") && oc.contains("\"zai\": { \"models\": {}, },"));
            assert_eq!(jsonc_get_string(&oc, &["provider", "vibe-proxy", "options", "baseURL"]).as_deref(), Some("http://127.0.0.1:8788/openai/v1"));
            let pm: Value = serde_json::from_slice(&std::fs::read(pi_models(&home)).unwrap()).unwrap();
            assert!(pm["providers"]["nanogpt"]["baseUrl"] == "https://n");
            assert_eq!(pm["providers"]["vibe-proxy"]["baseUrl"], "http://127.0.0.1:8788/openai/v1");
            let ps: Value = serde_json::from_slice(&std::fs::read(pi_settings(&home)).unwrap()).unwrap();
            assert_eq!(ps["theme"], "dark");
            assert_eq!((ps["defaultProvider"].as_str().unwrap(), ps["defaultModel"].as_str().unwrap()), ("vibe-proxy", model));
            let goose = std::fs::read_to_string(goose_config(&home)).unwrap();
            assert_eq!(yaml_get_nested(&goose, "anthropic", "ANTHROPIC_API_KEY").as_deref(), Some("old"));
            assert_eq!(yaml_get_nested(&goose, "openai", "OPENAI_HOST").as_deref(), Some("http://127.0.0.1:8788/openai"));
            let oc_json: Value = serde_json::from_slice(&std::fs::read(openclaw_config(&home)).unwrap()).unwrap();
            assert_eq!(oc_json["gateway"]["port"], 18789);
            assert_eq!(oc_json["agents"]["defaults"]["model"]["primary"], "vibe-proxy/mistral-large-4-0");
            assert_eq!(oc_json["agents"]["defaults"]["models"]["vibe-proxy/mistral-large-4-0"], json!({}));
            assert!(oc_json["agents"]["defaults"]["models"]["zai/glm-5"].is_object());
            let patch = std::fs::read_to_string(home.join(".dsh/profiles/web/cordis.patch.yml")).unwrap();
            assert!(patch.contains("      vibe-proxy:\n") && patch.contains("      zai:\n        apiKeyEnv: ZAI"));
            assert!(patch.contains("    provider: vibe-proxy\n") && patch.contains("    model: mistral-large-4-0\n"));
            std::fs::remove_dir_all(&home).ok();
        });
    }

    #[test]
    fn apply_creates_missing_configs_and_requires_key_only_where_needed() {
        let home = tmp_home("fresh");
        let base = "http://127.0.0.1:8788";
        with_xdg(&home, || {
            for (id, _, _) in AGENTS {
                assert!(!agent_installed(&home, id) || on_path(id));
                let err = apply_agent(&home, id, &setup(&info("mistral-small-latest"), base, None, None)).err();
                match *id {
                    // 이 쪽은 설정에 키가 없어도 인증 헤더 없이 보내고 프록시가 저장된 키를 넣는다
                    "codex" | "opencode" | "openclaw" => assert!(err.is_none(), "{}: {:?}", id, err),
                    // DSH 는 llm-pi-ai 패치가 있는 프로파일이 있어야 한다
                    "dsh" => assert!(err.unwrap().to_string().contains("no DSH profile")),
                    // 이 쪽은 키 없이는 아예 실행되지 않는다(Claude Code 로그인·pi /login 등)
                    _ => assert!(err.is_some(), "{} must require a key", id),
                }
            }
            apply_agent(&home, "codex", &setup(&info("mistral-small-latest"), base, None, None)).unwrap();
            assert_eq!(toml_get_top(&std::fs::read_to_string(codex_config(&home)).unwrap(), "model_provider").as_deref(), Some("vibe-proxy"));
            apply_agent(&home, "opencode", &setup(&info("mistral-small-latest"), base, None, None)).unwrap(); // 키 없어도 됨(프록시가 넣음)
            let oc = std::fs::read_to_string(opencode_config(&home)).unwrap();
            assert!(oc.contains("\"vibe-proxy/mistral-small-latest\"") && !oc.contains("apiKey"));
            // dsh: llm-pi-ai 패치가 있는 프로파일이 없으면 안내 메시지
            let e = apply_agent(&home, "dsh", &setup(&info("m"), base, None, None)).err().unwrap();
            assert!(e.to_string().contains("no DSH profile"));
            std::fs::create_dir_all(home.join(".dsh/profiles/tui")).unwrap();
            std::fs::write(home.join(".dsh/profiles/tui/cordis.patch.yml"), "- id: llm-pi-ai\n  config:\n    providers: {}\n- id: agent-default-model\n  config:\n    provider: x\n    model: y\n").unwrap();
            apply_agent(&home, "dsh", &setup(&info("mistral-small-latest"), base, None, None)).unwrap();
            assert_eq!(agent_status(&home, "dsh", base).as_deref(), Some("mistral-small-latest"));
            assert!(apply_agent(&home, "nope", &setup(&info("m"), base, None, None)).is_err());
            std::fs::remove_dir_all(&home).ok();
        });
    }

    /// reasoning level 을 골랐을 때: pi·DSH·Codex 설정에 effort 가 들어가고,
    /// Claude Code 는 설정 대신 캐시에 기록해 /claude 라우트가 주입하게 한다.
    /// OpenCode 는 level 화면이 없다 — 모델에 모든 variants 를 넣고 기본 effort 는 프록시가 넣는다.
    #[test]
    fn apply_with_a_reasoning_level() {
        let home = tmp_home("levels");
        let base = "http://127.0.0.1:8788";
        with_xdg(&home, || {
            std::fs::create_dir_all(home.join(".dsh/profiles/web")).unwrap();
            std::fs::write(home.join(".dsh/profiles/web/cordis.patch.yml"), "- id: llm-pi-ai\n  config:\n    providers: {}\n- id: agent-default-model\n  config:\n    provider: x\n").unwrap();
            let m = info("mistral-large-4-0");
            for (id, _, _) in AGENTS {
                apply_agent(&home, id, &setup(&m, base, Some("k:1"), Some("high"))).unwrap_or_else(|e| panic!("{}: {}", id, e));
            }
            let oc_raw = ocj_raw(&home);
            assert!(oc_raw.contains("\"variants\": {") && oc_raw.contains("\"high\": {") && oc_raw.contains("\"reasoningEffort\": \"high\""));
            assert!(oc_raw.contains("\"reasoning\": true") && !oc_raw.contains("capabilities"));
            assert!(oc_raw.contains("\"limit\": {") && oc_raw.contains("\"context\": 1048576"));
            assert!(oc_raw.contains("\"modalities\": {") && oc_raw.contains("\"image\""));
            // 모델 entry 에 options(굳은 기본 effort)를 남기지 않는다 — variants 로 충분
            let ocj: Value = jsonc_find(&oc_raw, &["provider", "vibe-proxy", "models", "mistral-large-4-0"])
                .and_then(|m| serde_json::from_slice::<Value>(oc_raw.as_bytes()[m.value_start..m.value_end].as_ref()).ok())
                .unwrap();
            assert!(ocj.get("options").is_none(), "{}", oc_raw);
            let pm: Value = serde_json::from_slice(&std::fs::read(pi_models(&home)).unwrap()).unwrap();
            let pme = &pm["providers"]["vibe-proxy"]["models"][0];
            assert_eq!(pme["reasoning"], true);
            assert_eq!(pme["thinkingLevelMap"]["high"], "high");
            assert_eq!(pme["thinkingLevelMap"]["off"], "none");
            assert_eq!(pme["thinkingLevelMap"]["max"], Value::Null);
            assert_eq!(pme["contextWindow"], 1048576);
            assert_eq!(pme["input"], json!(["text", "image"]));
            let codex = std::fs::read_to_string(codex_config(&home)).unwrap();
            assert_eq!(toml_get_top(&codex, "model_reasoning_effort").as_deref(), Some("high"));
            let patch = std::fs::read_to_string(home.join(".dsh/profiles/web/cordis.patch.yml")).unwrap();
            assert!(patch.contains("            reasoningEfforts:\n              'off': null\n              low: low\n              high: high\n"));
            assert!(patch.contains("    reasoningEffort: high\n"));
            assert!(patch.contains("              supportsReasoningEffort: true\n"));
            // Claude Code: 캐시에 기록
            let (_, cache) = load_model_cache().unwrap();
            assert_eq!(cache["mistral-large-4-0"].effort.as_deref(), Some("high"));
            // level 없이 다시 적용하면 캐시의 effort 는 지워진다
            apply_agent(&home, "claude", &setup(&m, base, Some("k:1"), None)).unwrap();
            let (_, cache) = load_model_cache().unwrap();
            assert_eq!(cache["mistral-large-4-0"].effort, None);
            // 'none' 을 고르면 DSH 에는 off 로 간다
            apply_agent(&home, "dsh", &setup(&m, base, None, Some("none"))).unwrap();
            assert!(std::fs::read_to_string(home.join(".dsh/profiles/web/cordis.patch.yml")).unwrap().contains("    reasoningEffort: off\n"));
            std::fs::remove_dir_all(&home).ok();
        });
    }

    /// OpenCode 는 모델을 누적 적용한다 — 여러 모델을 고르면 provider.vibe-proxy.models 에
    /// 전부 남아 에이전트 내부 피커(provider/model#variant)에서 고를 수 있다.
    #[test]
    fn opencode_models_accumulate_and_variants_carry_all_levels() {
        let home = tmp_home("accumulate");
        let base = "http://127.0.0.1:8788";
        with_xdg(&home, || {
            let a = info("mistral-large-4-0");
            let b = ModelInfo { reasoning: vec!["none".into(), "high".into()], ..info("mistral-medium-latest") };
            apply_agent(&home, "opencode", &setup(&a, base, Some("k:1"), None)).unwrap();
            apply_agent(&home, "opencode", &setup(&b, base, Some("k:1"), None)).unwrap();
            let raw = ocj_raw(&home);
            let get = |m: &str| {
                jsonc_find(&raw, &["provider", "vibe-proxy", "models", m])
                    .and_then(|x| serde_json::from_slice::<Value>(raw.as_bytes()[x.value_start..x.value_end].as_ref()).ok())
                    .unwrap()
            };
            // 둘 다 남는다
            assert!(get("mistral-large-4-0").get("variants").is_some());
            assert!(get("mistral-medium-latest").get("variants").is_some());
            // variants 는 각 모델이 받는 level 전부
            let va = get("mistral-large-4-0")["variants"].as_object().unwrap().clone();
            assert_eq!(va.keys().map(String::as_str).collect::<Vec<_>>(), ["none", "low", "high"]);
            let vb = get("mistral-medium-latest")["variants"].as_object().unwrap().clone();
            assert_eq!(vb.keys().map(String::as_str).collect::<Vec<_>>(), ["none", "high"]);
            // 기본 모델은 마지막에 고른 것
            assert_eq!(jsonc_get_string(&raw, &["model"]).as_deref(), Some("vibe-proxy/mistral-medium-latest"));
            // 이미 적힌 모델은 같은 내용으로 다시 써도 백업이 늘지 않는다(멱등)
            apply_agent(&home, "opencode", &setup(&a, base, Some("k:1"), None)).unwrap();
            assert_eq!(backups(&home), 2);
            std::fs::remove_dir_all(&home).ok();
        });
    }

    /// pi·OpenClaw·DSH·Codex·Claude Code — 두 모델을 연달아 적용하면 에이전트의
    /// 모델 목록/피커 슬롯에 둘 다 남는다. 기본값은 마지막에 고른 모델.
    #[test]
    fn models_accumulate_for_every_list_agent() {
        let home = tmp_home("accumulate-all");
        let base = "http://127.0.0.1:8788";
        with_xdg(&home, || {
            std::fs::create_dir_all(home.join(".dsh/profiles/web")).unwrap();
            std::fs::write(home.join(".dsh/profiles/web/cordis.patch.yml"), "- id: llm-pi-ai\n  config:\n    providers:\n      zai:\n        apiKeyEnv: ZAI\n- id: agent-default-model\n  config:\n    provider: zai\n    model: glm\n").unwrap();
            let a = info("mistral-large-4-0");
            let b = info("mistral-medium-latest");

            // pi: providers.vibe-proxy.models 배열 누적
            apply_agent(&home, "pi", &setup(&a, base, Some("k:1"), None)).unwrap();
            apply_agent(&home, "pi", &setup(&b, base, Some("k:1"), None)).unwrap();
            let pm: Value = serde_json::from_slice(&std::fs::read(pi_models(&home)).unwrap()).unwrap();
            let ids: Vec<&str> = pm["providers"]["vibe-proxy"]["models"].as_array().unwrap().iter().map(|m| m["id"].as_str().unwrap()).collect();
            assert_eq!(ids, ["mistral-large-4-0", "mistral-medium-latest"]);
            let ps: Value = serde_json::from_slice(&std::fs::read(pi_settings(&home)).unwrap()).unwrap();
            assert_eq!(ps["defaultModel"], "mistral-medium-latest"); // 마지막에 고른 것

            // OpenClaw: models.providers.vibe-proxy.models + 허용 목록
            std::fs::create_dir_all(agent_dir(&home, "openclaw")).unwrap();
            std::fs::write(openclaw_config(&home), "{\"agents\": {\"defaults\": {\"model\": {\"primary\": \"zai/glm-5\"}, \"models\": {\"zai/glm-5\": {}}}}}\n").unwrap();
            apply_agent(&home, "openclaw", &setup(&a, base, Some("k:1"), None)).unwrap();
            apply_agent(&home, "openclaw", &setup(&b, base, Some("k:1"), None)).unwrap();
            let oc: Value = serde_json::from_slice(&std::fs::read(openclaw_config(&home)).unwrap()).unwrap();
            let oc_ids: Vec<&str> = oc["models"]["providers"]["vibe-proxy"]["models"].as_array().unwrap().iter().map(|m| m["id"].as_str().unwrap()).collect();
            assert_eq!(oc_ids, ["mistral-large-4-0", "mistral-medium-latest"]);
            assert_eq!(oc["agents"]["defaults"]["model"]["primary"], "vibe-proxy/mistral-medium-latest");
            for m in ["mistral-large-4-0", "mistral-medium-latest"] {
                assert!(oc["agents"]["defaults"]["models"][format!("vibe-proxy/{}", m)].is_object(), "{} allowlisted", m);
            }

            // DSH: vibe-proxy 블록의 models 목록 누적
            apply_agent(&home, "dsh", &setup(&a, base, None, None)).unwrap();
            apply_agent(&home, "dsh", &setup(&b, base, None, None)).unwrap();
            let patch = std::fs::read_to_string(home.join(".dsh/profiles/web/cordis.patch.yml")).unwrap();
            assert!(patch.contains("          - id: mistral-large-4-0\n"));
            assert!(patch.contains("          - id: mistral-medium-latest\n"));
            assert!(patch.contains("    provider: vibe-proxy\n    model: mistral-medium-latest\n"));

            // Codex: 카탈로그 파일에 vibe-proxy 항목 누적(번들과 함께)
            apply_agent(&home, "codex", &setup(&a, base, None, None)).unwrap();
            apply_agent(&home, "codex", &setup(&b, base, None, None)).unwrap();
            if codex_catalog_path(&home).exists() {
                let cat: Value = serde_json::from_slice(&std::fs::read(codex_catalog_path(&home)).unwrap()).unwrap();
                let slugs: Vec<&str> = cat["models"].as_array().unwrap().iter().map(|m| m["slug"].as_str().unwrap()).collect();
                assert!(slugs.contains(&"mistral-large-4-0") && slugs.contains(&"mistral-medium-latest"));
                assert!(slugs.iter().any(|s| s.starts_with("gpt")), "bundled kept");
            }
            assert_eq!(toml_get_top(&std::fs::read_to_string(codex_config(&home)).unwrap(), "model").as_deref(), Some("mistral-medium-latest"));

            // Claude Code: /model 피커의 opus·sonnet·haiku 슬롯에 누적
            apply_agent(&home, "claude", &setup(&a, base, Some("k:1"), None)).unwrap();
            let c: Value = serde_json::from_slice(&std::fs::read(claude_settings(&home)).unwrap()).unwrap();
            for slot in ["ANTHROPIC_MODEL", "ANTHROPIC_DEFAULT_OPUS_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL", "ANTHROPIC_DEFAULT_HAIKU_MODEL"] {
                assert_eq!(c["env"][slot], "mistral-large-4-0", "{} all slots on first apply", slot);
            }
            apply_agent(&home, "claude", &setup(&b, base, Some("k:1"), None)).unwrap();
            let c: Value = serde_json::from_slice(&std::fs::read(claude_settings(&home)).unwrap()).unwrap();
            assert_eq!(c["env"]["ANTHROPIC_MODEL"], "mistral-medium-latest");
            assert_eq!(c["env"]["ANTHROPIC_DEFAULT_OPUS_MODEL"], "mistral-medium-latest"); // 최신 = opus
            assert_eq!(c["env"]["ANTHROPIC_DEFAULT_SONNET_MODEL"], "mistral-large-4-0"); // 그 전 = sonnet
            assert_eq!(c["env"]["ANTHROPIC_DEFAULT_HAIKU_MODEL"], "mistral-medium-latest"); // 목록이 짧으면 최신으로
            assert_eq!(c["env"]["ANTHROPIC_DEFAULT_OPUS_MODEL_NAME"], "mistral-medium-latest (vibe-proxy)");
            std::fs::remove_dir_all(&home).ok();
        });
    }

    /// codex 카탈로그 항목: reasoning 없는 모델도 supported_reasoning_levels(빈 배열)가
    /// 있어야 codex 가 파싱을 거부하지 않는다.
    #[test]
    fn codex_catalog_entry_tolerates_models_without_reasoning() {
        let home = tmp_home("catalog-noreason");
        with_xdg(&home, || {
            let bundled = json!({"models": [{
                "slug": "gpt-x", "display_name": "GPT X", "shell_type": "unified_exec",
                "model_messages": { "instructions_template": "prompt" },
            }]});
            let plain = ModelInfo { reasoning: Vec::new(), ..info("mistral-embed-x") };
            let cat = codex_merge_catalog(&codex_catalog_path(&home), Some(&bundled), &plain).unwrap();
            let e = cat["models"].as_array().unwrap().iter().find(|m| m["slug"] == "mistral-embed-x").unwrap();
            assert_eq!(e["supported_reasoning_levels"], json!([]));
            assert!(e.get("default_reasoning_level").is_none());
            assert_eq!(e["model_messages"]["instructions_template"], "prompt"); // 번들 프롬프트 승계
            assert_eq!(e["x_vibe_proxy"], true);
            // 번들 소스가 없으면 카탈로그를 못 만든다(파일이 이미 있으면 그것으로)
            assert!(codex_merge_catalog(&codex_catalog_path(&home), None, &plain).is_none());
            std::fs::create_dir_all(codex_catalog_path(&home).parent().unwrap()).unwrap();
            std::fs::write(codex_catalog_path(&home), serde_json::to_string(&cat).unwrap()).unwrap();
            assert!(codex_merge_catalog(&codex_catalog_path(&home), None, &plain).is_some()); // 기존 파일에서 번들 재활용
            std::fs::remove_dir_all(&home).ok();
        });
    }

    /// 모든 에이전트 왕복: 적용(원래 값 기록) → restore → 원래 provider 로 → 재적용 → 다시 vibe-proxy.
    /// 기록은 키 단위라 그 사이 바뀐 다른 설정은 건드리지 않는다.
    #[test]
    fn off_on_round_trip_restores_the_previous_selection() {
        let home = tmp_home("restore");
        let base = "http://127.0.0.1:8788";
        with_xdg(&home, || {
            std::fs::create_dir_all(home.join(".claude")).unwrap();
            std::fs::write(claude_settings(&home), "{\"env\": {\"ANTHROPIC_AUTH_TOKEN\": \"zai\", \"ANTHROPIC_BASE_URL\": \"https://api.z.ai/api/anthropic\"}, \"permissions\": {}, \"model\": \"opus\"}\n").unwrap();
            std::fs::create_dir_all(home.join(".codex")).unwrap();
            std::fs::write(codex_config(&home), "model = \"gpt-5.5\"\n\n[projects.\"/x\"]\ntrust_level = \"trusted\"\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "opencode")).unwrap();
            std::fs::write(opencode_config(&home), "{\n  // c\n  \"model\": \"zai/glm\",\n  \"provider\": {},\n}\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "pi")).unwrap();
            std::fs::write(pi_models(&home), "{\"providers\": {}}\n").unwrap();
            std::fs::write(pi_settings(&home), "{\"theme\": \"dark\"}\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "goose")).unwrap();
            std::fs::write(goose_config(&home), "GOOSE_PROVIDER: anthropic\nGOOSE_MODEL: claude-x\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "hermes")).unwrap();
            std::fs::write(hermes_config(&home), "model:\n  default: gpt-4o\n  provider: openai\n").unwrap();
            std::fs::create_dir_all(agent_dir(&home, "openclaw")).unwrap();
            std::fs::write(openclaw_config(&home), "{\"agents\": {\"defaults\": {\"model\": {\"primary\": \"zai/glm-5\"}, \"models\": {\"zai/glm-5\": {}}}}}\n").unwrap();
            std::fs::create_dir_all(home.join(".dsh/profiles/web")).unwrap();
            std::fs::write(home.join(".dsh/profiles/web/cordis.patch.yml"), "- id: llm-pi-ai\n  config:\n    providers:\n      zai:\n        apiKeyEnv: ZAI\n- id: agent-default-model\n  config:\n    provider: zai\n    model: glm\n").unwrap();

            let m = info("mistral-large-4-0");
            for (id, _, _) in AGENTS {
                apply_tracked(&home, id, &setup(&m, base, Some("k:1"), Some("high"))).unwrap_or_else(|e| panic!("{}: {}", id, e));
            }
            let state = load_agents_state();
            let prev = |id: &str, k: &str| state[id]["previous"][k].clone();
            assert_eq!(prev("claude", "env.ANTHROPIC_BASE_URL"), "https://api.z.ai/api/anthropic");
            assert_eq!(prev("claude", "env.ANTHROPIC_API_KEY"), Value::Null); // 원래 없던 키
            assert_eq!(prev("codex", "model"), "gpt-5.5");
            assert_eq!(prev("codex", "model_provider"), Value::Null);
            assert_eq!(prev("opencode", "model"), "zai/glm");
            assert_eq!(prev("pi", "defaultProvider"), Value::Null);
            assert_eq!(prev("goose", "GOOSE_PROVIDER"), "anthropic");
            assert_eq!(prev("hermes", "model.provider"), "openai");
            assert_eq!(prev("openclaw", "agents.defaults.model.primary"), "zai/glm-5");
            let dsh_prev = state["dsh"]["previous"].as_object().unwrap();
            assert_eq!(dsh_prev.len(), 1);
            assert_eq!(dsh_prev.values().next().unwrap()["provider"], "zai");
            for (id, _, _) in AGENTS {
                assert!(record_in(&state, id).unwrap().applied, "{}", id);
            }

            // 그 사이 사용자가 다른 설정을 바꿔도 restore 는 그걸 건드리지 않는다
            {
                let mut c = read_json_object(&claude_settings(&home)).unwrap();
                object_mut(&mut c, "permissions").insert("allow".into(), json!(["Bash(ls:*)"]));
                write_json_backup(&claude_settings(&home), &c).unwrap();
            }

            // off: 전부 원래대로
            let results = restore_agents(&home, None);
            assert_eq!(results.len(), AGENTS.len());
            assert!(results.iter().all(|r| r.2.is_ok()), "{:?}", results);
            let c: Value = serde_json::from_slice(&std::fs::read(claude_settings(&home)).unwrap()).unwrap();
            assert_eq!(c["env"]["ANTHROPIC_BASE_URL"], "https://api.z.ai/api/anthropic");
            assert_eq!(c["env"]["ANTHROPIC_AUTH_TOKEN"], "zai");
            assert!(c["env"].get("ANTHROPIC_API_KEY").is_none() && c["env"].get("ANTHROPIC_MODEL").is_none());
            assert_eq!(c["model"], "opus");
            assert_eq!(c["permissions"]["allow"][0], "Bash(ls:*)"); // 중간에 추가한 것 유지
            let codex = read_trimmed(&codex_config(&home));
            assert_eq!(toml_get_top(&codex, "model").as_deref(), Some("gpt-5.5"));
            assert!(toml_get_top(&codex, "model_provider").is_none() && toml_get_top(&codex, "model_reasoning_effort").is_none());
            assert!(codex.contains("[model_providers.vibe-proxy]")); // 프로바이더 표는 남는다
            let oc = read_trimmed(&opencode_config(&home));
            assert_eq!(jsonc_get_string(&oc, &["model"]).as_deref(), Some("zai/glm"));
            assert!(oc.contains("// c") && oc.contains("\"vibe-proxy\""));
            let ps: Value = serde_json::from_slice(&std::fs::read(pi_settings(&home)).unwrap()).unwrap();
            assert!(ps.get("defaultProvider").is_none() && ps.get("defaultModel").is_none());
            assert_eq!(ps["theme"], "dark");
            let goose = read_trimmed(&goose_config(&home));
            assert_eq!(yaml_get_top(&goose, "GOOSE_PROVIDER").as_deref(), Some("anthropic"));
            assert_eq!(yaml_get_top(&goose, "GOOSE_MODEL").as_deref(), Some("claude-x"));
            assert!(yaml_get_nested(&goose, "openai", "OPENAI_HOST").is_some());
            let hermes = read_trimmed(&hermes_config(&home));
            assert_eq!(yaml_get_nested(&hermes, "model", "provider").as_deref(), Some("openai"));
            assert_eq!(yaml_get_nested(&hermes, "model", "default").as_deref(), Some("gpt-4o"));
            assert!(yaml_get_nested(&hermes, "model", "api_key").is_none());
            let ocj: Value = serde_json::from_slice(&std::fs::read(openclaw_config(&home)).unwrap()).unwrap();
            assert_eq!(ocj["agents"]["defaults"]["model"]["primary"], "zai/glm-5");
            assert!(ocj["agents"]["defaults"]["models"]["vibe-proxy/mistral-large-4-0"].is_object());
            let patch = read_trimmed(&home.join(".dsh/profiles/web/cordis.patch.yml"));
            assert!(patch.contains("    provider: zai\n    model: glm\n") && !patch.contains("    reasoningEffort:"));
            assert!(patch.contains("      vibe-proxy:"));
            for (id, _, _) in AGENTS {
                assert!(!record_in(&load_agents_state(), id).unwrap().applied, "{}", id);
                assert_eq!(agent_status(&home, id, base), None, "{}", id);
            }
            let again = restore_agents(&home, None); // 이미 되돌린 상태 — 조용히 통과
            assert!(again.iter().all(|r| r.2.is_ok()));

            // on: 다시 vibe-proxy 로, previous 는 그대로
            let reap = reapply_paused(&home, base, Some("k:1"));
            assert_eq!(reap.len(), AGENTS.len());
            assert!(reap.iter().all(|r| r.2.is_ok()), "{:?}", reap);
            for (id, _, _) in AGENTS {
                assert_eq!(agent_status(&home, id, base).as_deref(), Some("mistral-large-4-0"), "{}", id);
                assert!(record_in(&load_agents_state(), id).unwrap().applied);
            }
            assert!(reapply_paused(&home, base, Some("k:1")).is_empty()); // 적용된 건 다시 안 건드림
            assert_eq!(load_agents_state()["claude"]["previous"]["env.ANTHROPIC_BASE_URL"], "https://api.z.ai/api/anthropic");
            // 모델을 바꿔 다시 적용해도 원래 값은 유지
            apply_tracked(&home, "claude", &setup(&info("mistral-small-latest"), base, Some("k:1"), None)).unwrap();
            let st = load_agents_state();
            assert_eq!(st["claude"]["model"], "mistral-small-latest");
            assert_eq!(st["claude"]["previous"]["model"], "opus");
            assert_eq!(st["claude"]["level"], Value::Null);
            // 하나만 되돌리기 + 기록 없는 것은 빈 결과
            restore_agents(&home, Some("claude"));
            assert!(agent_status(&home, "claude", base).is_none());
            assert_eq!(agent_status(&home, "codex", base).as_deref(), Some("mistral-large-4-0"));
            assert!(restore_agents(&home, Some("goose-x")).is_empty());
            assert!(agents_summary(&home).unwrap().contains("Claude Code → mistral-small-latest (paused)"));
            std::fs::remove_dir_all(&home).ok();
        });
    }

    /// 기록 없이(옛 버전으로) 적용된 에이전트: 처음 기록할 때 현재 값이 vibe-proxy 를 가리키면
    /// 가장 오래된 백업에서 원래 provider 를 찾아 previous 로 삼는다.
    #[test]
    fn untracked_takeover_recovers_previous_from_the_oldest_backup() {
        let home = tmp_home("migrate");
        let base = "http://127.0.0.1:8788";
        with_xdg(&home, || {
            std::fs::create_dir_all(home.join(".claude")).unwrap();
            std::fs::write(claude_settings(&home), "{\"env\": {\"ANTHROPIC_BASE_URL\": \"https://api.z.ai/api/anthropic\", \"ANTHROPIC_AUTH_TOKEN\": \"zai\"}, \"model\": \"opus\"}\n").unwrap();
            let m = info("mistral-large-4-0");
            // 옛 버전처럼 기록 없이 두 번 적용(백업이 두 개 생긴다)
            apply_agent(&home, "claude", &setup(&m, base, Some("k:1"), None)).unwrap();
            apply_agent(&home, "claude", &setup(&info("mistral-small-latest"), base, Some("k:1"), None)).unwrap();
            let prev = capture_previous(&home, "claude");
            assert_eq!(prev["env.ANTHROPIC_BASE_URL"], "https://api.z.ai/api/anthropic");
            assert_eq!(prev["env.ANTHROPIC_AUTH_TOKEN"], "zai");
            assert_eq!(prev["model"], "opus");
            // 이제 추적하면서 적용 → restore → z.ai 로 돌아간다
            apply_tracked(&home, "claude", &setup(&m, base, Some("k:1"), None)).unwrap();
            restore_agents(&home, Some("claude"));
            let c: Value = serde_json::from_slice(&std::fs::read(claude_settings(&home)).unwrap()).unwrap();
            assert_eq!(c["env"]["ANTHROPIC_BASE_URL"], "https://api.z.ai/api/anthropic");
            assert_eq!(c["env"]["ANTHROPIC_AUTH_TOKEN"], "zai");
            assert!(c["env"].get("ANTHROPIC_API_KEY").is_none());
            // 파일이 아예 없던 에이전트는 모든 키가 "원래 없음" → restore 가 지운다
            apply_tracked(&home, "codex", &setup(&m, base, None, None)).unwrap();
            let prev = load_agents_state()["codex"]["previous"].clone();
            assert_eq!(prev["model"], Value::Null);
            restore_agents(&home, Some("codex"));
            let t = read_trimmed(&codex_config(&home));
            assert!(toml_get_top(&t, "model").is_none() && toml_get_top(&t, "model_provider").is_none());
            // 백업이 없고 이미 ours 인 상태면 그대로 둔다(어떻게든 복구 가능)
            assert!(!selection_is_ours("codex", &capture_previous(&home, "codex")));
            std::fs::remove_dir_all(&home).ok();
        });
    }

    #[test]
    fn removal_editors() {
        let t = "{\n  // c\n  \"a\": 1,\n  \"model\": \"x\",\n  \"z\": { \"q\": 1, },\n  \"last\": true\n}\n";
        let r = jsonc_remove(t, &["model"]).unwrap();
        assert_eq!(r, "{\n  // c\n  \"a\": 1,\n  \"z\": { \"q\": 1, },\n  \"last\": true\n}\n");
        let r = jsonc_remove(&r, &["last"]).unwrap();
        assert!(r.contains("\"z\": { \"q\": 1, }\n}"), "{:?}", r);
        assert!(jsonc_remove(&r, &["nope"]).is_none());
        assert_eq!(jsonc_remove("{\"a\":1}", &["a"]).unwrap(), "{}");
        let t = "model = \"m\"\nmodel_provider = \"vibe-proxy\"\nmodel_reasoning_effort = \"high\"\n\n[x]\ny = 1\n";
        let r = toml_remove_top(&toml_remove_top(&toml_remove_top(t, "model_provider"), "model_reasoning_effort"), "model");
        assert_eq!(r, "\n[x]\ny = 1\n");
        let t = "GOOSE_PROVIDER: openai\nGOOSE_MODE: auto\nGOOSE_MODEL: m\nopenai:\n  OPENAI_HOST: h\n  OPENAI_API_KEY: k\n";
        let r = yaml_remove_nested(&yaml_remove_top(t, "GOOSE_PROVIDER"), "openai", "OPENAI_API_KEY");
        assert_eq!(r, "GOOSE_MODE: auto\nGOOSE_MODEL: m\nopenai:\n  OPENAI_HOST: h\n");
        assert_eq!(yaml_remove_top("a: 1\n", "nope"), "a: 1\n");
        assert_eq!(yaml_remove_nested("model:\n  default: x\n", "model", "default"), "model:\n");
        let mut obj = json!({"a": {"b": 1, "c": 2}}).as_object().unwrap().clone();
        assert_eq!(json_remove_path(&mut obj, "a.b"), Some(json!(1)));
        assert_eq!(obj, json!({"a": {"c": 2}}).as_object().unwrap().clone());
    }

    /// Vibe CLI 모양의 metadata: CLI 필드 전부(문자열) + 클라이언트 metadata 보존,
    /// call_type 은 마지막이 tool 결과일 때만 secondary_call, id 는 내용 기반으로 일정.
    #[test]
    fn vibe_metadata_matches_the_cli_shape() {
        let body: Map<String, Value> = serde_json::from_value(json!({
            "model": "m", "stream": true, "metadata": {"team": "x"},
            "messages": [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": [{"type": "text", "text": "first question"}]},
                {"role": "assistant", "content": "ok"},
                {"role": "user", "content": [{"type": "text", "text": "second question"}]}
            ]
        })).unwrap();
        let md = vibe_metadata(&body);
        for k in ["call_source", "call_type", "host_kind", "version", "os", "arch", "agent_entrypoint", "agent_version", "client_name", "client_version", "session_id", "message_id", "team"] {
            assert!(md.get(k).and_then(Value::as_str).is_some(), "{} missing/not a string", k);
        }
        assert_eq!(md["call_source"], "vibe_code");
        assert_eq!(md["call_type"], "main_call");
        assert_eq!(md["host_kind"], "local");
        assert_eq!(md["client_name"], "vibe_client");
        assert_eq!(md["version"], md["agent_version"]);
        assert_eq!(md["version"], md["client_version"]);
        assert_eq!(md["os"], platform_id());
        assert_eq!(md["team"], "x"); // 클라이언트 필드 보존
        assert_ne!(md["session_id"], md["message_id"]); // 첫 user 와 마지막 user 이 다르다
        assert_eq!(md["session_id"].as_str().unwrap().len(), 36);
        // 같은 첫 메시지로 이어지는 턴: session_id 동일, tool 결과가 마지막이면 secondary_call
        let mut turn2 = body.clone();
        turn2.get_mut("messages").unwrap().as_array_mut().unwrap().push(json!({"role": "tool", "tool_call_id": "c", "content": "out"}));
        let md2 = vibe_metadata(&turn2);
        assert_eq!(md2["session_id"], md["session_id"]);
        assert_eq!(md2["message_id"], md["message_id"]);
        assert_eq!(md2["call_type"], "secondary_call");
        // Responses API input 도 같은 기준
        let codex: Map<String, Value> = serde_json::from_value(json!({"model": "m", "input": [
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]},
            {"type": "function_call_output", "call_id": "x", "output": "o"}
        ]})).unwrap();
        let md3 = vibe_metadata(&codex);
        assert_eq!(md3["call_type"], "secondary_call");
        assert!(md3.get("session_id").is_some());
        // metadata 가 객체가 아니면 대체, 없으면 새로
        let flat: Map<String, Value> = serde_json::from_value(json!({"model": "m", "metadata": "bad", "messages": []})).unwrap();
        assert!(vibe_metadata(&flat).get("call_source").is_some());
        assert_eq!(content_id("a"), content_id("a"));
        assert_ne!(content_id("a"), content_id("b"));
        assert!(vibe_user_agent().starts_with("mistral-client-python/Mistral-Vibe/"));
    }

    #[test]
    fn codex_prepare_body_filters_and_injects() {
        let body = br#"{"model":"m","stream":true,"tools":[{"type":"function","name":"exec"},{"type":"web_search"},{"type":"namespace","name":"g","tools":[]}],"tool_choice":"auto","parallel_tool_calls":true,"reasoning":{"effort":"xhigh","summary":"auto"},"store":false,"include":["reasoning.encrypted_content"],"metadata":{"a":1}}"#;
        let out: Value = serde_json::from_slice(&codex_prepare_body(body).unwrap()).unwrap();
        assert_eq!(out["tools"], json!([{"type":"function","name":"exec"}]));
        assert_eq!(out["reasoning"], json!({"summary":"auto"}));
        assert_eq!(out["metadata"]["a"], 1);
        assert_eq!(out["metadata"]["call_source"], "vibe_code");
        assert_eq!(out["store"], false);
        assert_eq!(out["include"], json!(["reasoning.encrypted_content"]));
        let only_builtin = br#"{"model":"m","tools":[{"type":"web_search"}],"tool_choice":"auto","reasoning":{"effort":"low"}}"#;
        let out: Value = serde_json::from_slice(&codex_prepare_body(only_builtin).unwrap()).unwrap();
        assert!(out.get("tools").is_none() && out.get("tool_choice").is_none() && out.get("reasoning").is_none());
        assert!(codex_prepare_body(b"[1]").is_none());
    }

    #[test]
    fn keys_clipping_and_window() {
        assert_eq!(parse_key(b"\x1b[B"), (3, Key::Down));
        assert_eq!(parse_key(b"\x1b[A\x1b[B"), (3, Key::Up));
        assert_eq!(parse_key(b"\x1b[5~"), (4, Key::Up));
        assert_eq!(parse_key(b"\x1b"), (1, Key::Back));
        assert_eq!(parse_key(b"\r"), (1, Key::Enter));
        assert_eq!(parse_key(b"\x03"), (1, Key::Quit));
        assert_eq!(parse_key(b"\x7f"), (1, Key::Backspace));
        assert_eq!(parse_key(b"q"), (1, Key::Char('q')));
        assert_eq!(parse_key("한".as_bytes()), (3, Key::Char('한')));
        assert_eq!(parse_key(&[0xff]), (1, Key::Other));
        assert_eq!(window_start(0, 30), 0);
        assert_eq!(window_start(6, 30), 0);
        assert_eq!(window_start(20, 30), 14);
        assert_eq!(window_start(29, 30), 18);
        assert_eq!(window_start(3, 5), 0);
        assert_eq!(clip_line("abcdef", 3), "abc");
        assert_eq!(clip_line("가나다라", 5), "가나"); // 넓은 글자 2 칸
        assert_eq!(clip_line("ok", 100), "ok");
        assert_eq!(timestamp().len(), 16);
        assert!(timestamp().ends_with('Z'));
    }

    #[test]
    fn probe_classification_distinguishes_errors_from_no_reasoning() {
        assert_eq!(classify_first_probe(400, "reasoning_effort is not enabled for this model"), Some(Vec::new()));
        assert_eq!(classify_first_probe(400, "invalid model id"), None);
        assert_eq!(classify_first_probe(429, "rate limit exceeded"), None);
        assert_eq!(classify_first_probe(500, "internal server error"), None);
        assert_eq!(classify_second_probe(200, "").unwrap().len(), EFFORT_ORDER.len());
        assert_eq!(classify_second_probe(400, "reasoning_effort 'max' unsupported"), Some(vec!["xhigh".to_string()]));
        assert_eq!(classify_second_probe(502, "bad gateway"), None);
    }

    #[test]
    fn dsh_existing_models_after_other_provider_and_dsh_set_default_eof() {
        let patch = "- id: llm-pi-ai\n  config:\n    providers:\n      zai:\n        models:\n          - id: glm\n      vibe-proxy:\n        api: openai-completions\n        models:\n          - id: mistral-large-4-0\n            name: mistral-large-4-0 (vibe-proxy)\n          - id: mistral-medium-latest\n            name: mistral-medium-latest (vibe-proxy)\n- id: agent-default-model\n  config:\n    provider: vibe-proxy\n    model: mistral-medium-latest\n    reasoningEffort: high\n";
        let existing = dsh_existing_models(patch);
        assert_eq!(existing.len(), 2);
        assert!(existing[0].contains("mistral-large-4-0"));
        assert!(existing[1].contains("mistral-medium-latest"));

        // 제거 및 재삽입 시 범위 이탈/중복 없이 동작
        let cleared = dsh_set_default(patch, None, None, None).unwrap();
        assert!(!cleared.contains("    provider:") && !cleared.contains("    model:") && !cleared.contains("    reasoningEffort:"));
        let reinserted = dsh_set_default(&cleared, Some("zai"), Some("glm"), Some("low")).unwrap();
        assert!(reinserted.contains("    provider: zai\n") && reinserted.contains("    model: glm\n") && reinserted.contains("    reasoningEffort: low\n"));
    }

    #[test]
    fn cached_model_invalidates_across_xdg_and_resolve_prefers_exact_match() {
        let home1 = tmp_home("cache1");
        let home2 = tmp_home("cache2");
        with_xdg(&home1, || {
            let mut map = std::collections::BTreeMap::new();
            let mut m = info("mistral-large-4-0");
            m.effort = Some("high".into());
            map.insert("mistral-large-4-0".to_string(), m);
            let mut slash_m = info("org/custom-model");
            slash_m.effort = Some("low".into());
            map.insert("org/custom-model".to_string(), slash_m);
            let mut sub_m = info("custom-model");
            sub_m.effort = Some("medium".into());
            map.insert("custom-model".to_string(), sub_m);
            save_model_cache(now_secs(), &map).unwrap();

            assert_eq!(cached_model("mistral-large-4-0").unwrap().effort.as_deref(), Some("high"));
            // 전체 id 가 캐시에 있으면 prefix/model 로 깎지 않는다
            let (resolved, res_info) = resolve_cached("org/custom-model").unwrap();
            assert_eq!(resolved, "org/custom-model");
            assert_eq!(res_info.effort.as_deref(), Some("low"));
            // 없는 prefix 만 벗긴다
            let (resolved2, _) = resolve_cached("vibe/mistral-large-4-0").unwrap();
            assert_eq!(resolved2, "mistral-large-4-0");

            // /codex 도 캐시된 기본 effort 를 쓴다
            let codex_out = codex_prepare_body(br#"{"model":"vibe/mistral-large-4-0","input":[]}"#).unwrap();
            let cv: Value = serde_json::from_slice(&codex_out).unwrap();
            assert_eq!(cv["model"], "mistral-large-4-0");
            assert_eq!(cv["reasoning"]["effort"], "high");

            // 같은 초 안에 수정해도 파일 크기가 달라지면 캐시 무효화
            set_model_effort("mistral-large-4-0", Some("medium"));
            assert_eq!(cached_model("mistral-large-4-0").unwrap().effort.as_deref(), Some("medium"));
        });
        with_xdg(&home2, || {
            // 다른 XDG_CONFIG_HOME 에서는 이전 캐시가 보이지 않아야 함
            assert!(cached_model("mistral-large-4-0").is_none());
        });
        std::fs::remove_dir_all(&home1).ok();
        std::fs::remove_dir_all(&home2).ok();
    }
}
