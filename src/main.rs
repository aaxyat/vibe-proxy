//! vibe-proxy — api.mistral.ai 로컬 리버스 프록시
//!
//! chat/completions POST 본문에 metadata.call_source = "vibe_code" 를 주입해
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
//! 설계(메모리 최적화): std 동기 소켓 + rustls + serde_json. 비동기 런타임 없음.
//! 스레드-per-접속(스택 256KB), 업스트림은 요청마다 새 연결, 응답은 청크 스트리밍.
//! idle systemd 메모리 ≈ 0.4MB.
//!
//! 명령:
//!   vibe-proxy run [--host H] [--port P]   프록시 실행(기본 동작)
//!   vibe-proxy install [--host H] [--port P]
//!                                          systemd user 서비스로 설치+시작
//!   vibe-proxy update                       GitHub latest 릴리스로 자기 자신 교체
//!   vibe-proxy on / off / state            서비스 켜기·끄기·종합 상태
//!   vibe-proxy login [--key KEY]           Vibe API 키 저장(클라이언트가 키를
//!                                          안 보낼 때 프록시가 대신 넣음)
//!   vibe-proxy uninstall / purge           uninstall=서비스만, purge=전부(키·설정·바이너리)
//!   vibe-proxy help / version

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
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
        Some("login") => cmd_login(&args[1..]),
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
  vibe-proxy install    install and start the systemd service (safe to re-run)
  vibe-proxy update     update to the latest release and restart the service
  vibe-proxy state      show version, service, memory, listener, key
  vibe-proxy on         start the service
  vibe-proxy off        stop the service
  vibe-proxy login      store your Mistral Vibe API key
  vibe-proxy uninstall  remove the service (keeps your key)
  vibe-proxy purge      remove everything: service, key, config, binary

options  --host / --port   install and run only (default 127.0.0.1:8788)
         --key             login only (omit to type it, hidden)
routes   /v1      Mistral native, byte-for-byte
         /openai  …/openai/v1  responses flattened to OpenAI shape (grok CLI 등)
         /claude  …/claude     Anthropic Messages API translated (Claude Code 등)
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
fn cmd_uninstall() {
    let _ = systemctl(&["--user", "disable", "--now", SERVICE_NAME]);
    let _ = systemctl(&["--user", "daemon-reload"]);
    let _ = std::fs::remove_file(unit_path());
    println!("✓ service removed (key kept — vibe-proxy purge removes everything)");
}

/// 전부 제거: 서비스·키·설정·바이너리.
fn cmd_purge() {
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

fn cmd_on() {
    match systemctl(&["--user", "start", SERVICE_NAME]) {
        Some(o) if o.status.success() => println!("✓ vibe-proxy on"),
        Some(o) => eprintln!("failed: {}", String::from_utf8_lossy(&o.stderr).trim()),
        None => eprintln!("systemctl not available — is vibe-proxy installed? (vibe-proxy install)"),
    }
}

fn cmd_off() {
    match systemctl(&["--user", "stop", SERVICE_NAME]) {
        Some(o) if o.status.success() => println!("✓ vibe-proxy off"),
        Some(o) => eprintln!("failed: {}", String::from_utf8_lossy(&o.stderr).trim()),
        None => eprintln!("systemctl not available — is vibe-proxy installed? (vibe-proxy install)"),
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
    let listening = TcpStream::connect(("127.0.0.1", port.parse::<u16>().unwrap_or(8788)))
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
    let mut current = url.to_string();
    for _ in 0..6 {
        let (origin, host, path) = split_url(&current)?;
        let mut stream: Box<dyn ReadWrite> = connect_upstream(&origin)?;
        let req = format!(
            "GET {} HTTP/1.1\r\nHost: {}\r\nUser-Agent: vibe-proxy/{}\r\nAccept: application/octet-stream, application/vnd.github+json, application/json\r\nConnection: close\r\n\r\n",
            path, host, VERSION
        );
        stream.write_all(req.as_bytes())?;
        stream.flush()?;
        let mut ureader = BufReader::with_capacity(16384, stream);
        let status_line = read_line_capped(&mut ureader, HEAD_CAP)?;
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(502);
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
        let body = read_body_full(&mut ureader, ucl, uchunked)?;
        if (300..400).contains(&status) {
            if let Some((_, loc)) = uheaders.iter().find(|(k, _)| k == "location") {
                current = resolve_location(&current, loc);
                continue;
            }
        }
        return Ok((status, body));
    }
    Err(std::io::Error::new(std::io::ErrorKind::Other, "too many redirects"))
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
        loop {
            let szline = read_line_capped(ureader, 1024)?;
            let sz = usize::from_str_radix(
                szline
                    .trim_end_matches(['\r', '\n'])
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim(),
                16,
            )
            .unwrap_or(0);
            if sz == 0 {
                break;
            }
            if body.len() as u64 + sz as u64 > GET_CAP {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "too large"));
            }
            let start = body.len();
            body.resize(start + sz, 0);
            ureader.read_exact(&mut body[start..])?;
            let _ = read_line_capped(ureader, 16)?;
        }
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
    } else if let Ok(k) = std::env::var("VIBE_PROXY_API_KEY") {
        k
    } else {
        println!("Paste your Mistral Vibe API key (input hidden, Enter to save):");
        hide_stdin_echo();
        let mut line = String::new();
        if std::io::stdin().read_line(&mut line).is_err() || line.trim().is_empty() {
            restore_stdin_echo();
            eprintln!("no key entered — nothing saved");
            std::process::exit(1);
        }
        restore_stdin_echo();
        println!();
        line.trim().to_string()
    };
    if key.trim().is_empty() {
        eprintln!("empty key — nothing saved");
        std::process::exit(1);
    }
    let dir = config_dir();
    if let Err(e) = std::fs::create_dir_all(&dir) {
        eprintln!("failed to create {}: {}", dir.display(), e);
        std::process::exit(1);
    }
    let path = key_file_path();
    if let Err(e) = std::fs::write(&path, format!("{}\n", key.trim())) {
        eprintln!("failed to write {}: {}", path.display(), e);
        std::process::exit(1);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    println!("✓ key saved to {} (mode 600)", path.display());
    println!("  requests without an Authorization header now use this key.");
}

fn hide_stdin_echo() {
    let _ = std::process::Command::new("stty").arg("-echo").status();
}

fn restore_stdin_echo() {
    let _ = std::process::Command::new("stty").arg("echo").status();
}

// ---------------------------------------------------------------------------
// 프록시 코어
// ---------------------------------------------------------------------------

struct RequestHead {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    content_length: u64,
    expect_continue: bool,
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

    let content_length = header_get(&headers, "content-length")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let expect_continue = header_get(&headers, "expect")
        .map(|v| v.eq_ignore_ascii_case("100-continue"))
        .unwrap_or(false);
    let conn_close = header_get(&headers, "connection")
        .map(|v| v.to_ascii_lowercase().contains("close"))
        .unwrap_or(false);
    let close_after = conn_close || version == "HTTP/1.0";

    Ok(Some(RequestHead {
        method,
        path,
        headers,
        content_length,
        expect_continue,
        close_after,
    }))
}

fn run_proxy(args: &[String]) {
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

fn connect_upstream(upstream: &str) -> std::io::Result<Box<dyn ReadWrite>> {
    let (scheme, host_port) = upstream
        .split_once("://")
        .map(|(s, r)| (s.to_string(), r.to_string()))
        .unwrap_or(("https".into(), upstream.to_string()));
    let (host, port) = match host_port.rsplit_once(':') {
        Some((h, p)) => (h.to_string(), p.parse::<u16>().unwrap_or(443)),
        None => (host_port.clone(), if scheme == "http" { 80 } else { 443 }),
    };

    let tcp = TcpStream::connect((host.as_str(), port))?;
    tcp.set_read_timeout(Some(IO_TIMEOUT))?;
    tcp.set_write_timeout(Some(IO_TIMEOUT))?;
    tcp.set_nodelay(true)?;

    if scheme == "http" {
        return Ok(Box::new(tcp));
    }
    let name = rustls::pki_types::ServerName::try_from(host.as_str().to_string())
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

/// JSON 객체 본문에 metadata.call_source 를 병합한다.
/// 표준 JSON만, 유한 float만, i64/u64 정수만 다룬다(원본 사양과 같은 계약).
fn inject_metadata(body: &[u8]) -> Option<Vec<u8>> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    let mut obj = match value {
        serde_json::Value::Object(map) => map,
        _ => return None,
    };
    let mut md = match obj.get("metadata") {
        Some(serde_json::Value::Object(m)) => m.clone(),
        _ => serde_json::Map::new(),
    };
    md.insert("call_source".into(), serde_json::json!("vibe_code"));
    obj.insert("metadata".into(), serde_json::Value::Object(md));
    serde_json::to_vec(&serde_json::Value::Object(obj)).ok()
}

/// /openai 호환 경로의 chat/completions 본문 준비: metadata.call_source 주입과
/// 함께, 업스트림이 금지하는 역주행 필드(model_id·reasoning_content)를 messages
/// 에서 제거한다. Mistral 은 자기 응답의 model_id / reasoning_content 가 히스토리로
/// 돌아오면 422 extra_forbidden 로 거부한다(grok CLI 이 그대로 되돌려 보낸다).
fn compat_prepare_body(body: &[u8]) -> Option<Vec<u8>> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    let mut obj = match value {
        serde_json::Value::Object(map) => map,
        _ => return None,
    };
    if let Some(msgs) = obj.get_mut("messages").and_then(|m| m.as_array_mut()) {
        for m in msgs.iter_mut() {
            if let Some(o) = m.as_object_mut() {
                o.remove("model_id");
                o.remove("reasoning_content");
            }
        }
    }
    let mut md = match obj.get("metadata") {
        Some(serde_json::Value::Object(m)) => m.clone(),
        _ => serde_json::Map::new(),
    };
    md.insert("call_source".into(), serde_json::json!("vibe_code"));
    obj.insert("metadata".into(), serde_json::Value::Object(md));
    serde_json::to_vec(&serde_json::Value::Object(obj)).ok()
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

/// 호환 경로의 응답 릴레이.
/// SSE 라면 줄 단위로 변환해 흘려보내고, 아니면 본문 전체를 모아 한 번에 변환한다.
fn compat_relay<R: BufRead>(
    ureader: &mut R,
    ucl: Option<u64>,
    uchunked: bool,
    sse: bool,
    writer: &mut TcpStream,
    tr: &mut dyn LineTransform,
) -> std::io::Result<u64> {
    let mut total: u64 = 0;
    let mut buf = vec![0u8; 16384];
    let mut plain: Vec<u8> = Vec::new();
    let mut line: Vec<u8> = Vec::new();

    let mut on_payload = |payload: &[u8], writer: &mut TcpStream| -> std::io::Result<()> {
        if sse {
            line.extend_from_slice(payload);
            while let Some(pos) = line.iter().position(|&b| b == b'\n') {
                let l: Vec<u8> = line.drain(..=pos).collect();
                // 변환 결과가 빈 줄(흘려보낸 이벤트 등)이면 쓰지 않는다 —
                // 빈 청크는 곧 청크 본문의 끝("0\r\n\r\n")이라 응답이 끊긴다
                let out = tr.line(&l);
                if !out.is_empty() {
                    write_chunk(writer, &out)?;
                }
            }
        } else {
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
        loop {
            let szline = read_line_capped(ureader, 1024)?;
            let sz = usize::from_str_radix(
                szline
                    .trim_end_matches(['\r', '\n'])
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim(),
                16,
            )
            .unwrap_or(0);
            if sz == 0 {
                loop {
                    let tl = read_line_capped(ureader, 1024)?;
                    if tl.is_empty() || tl.trim_end_matches(['\r', '\n']).is_empty() {
                        break;
                    }
                }
                break;
            }
            let mut chunk = vec![0u8; sz];
            ureader.read_exact(&mut chunk)?;
            on_payload(&chunk, writer)?;
            total += sz as u64;
            let _ = read_line_capped(ureader, 16)?;
        }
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
            if !out.is_empty() {
                write_chunk(writer, &out)?;
            }
        }
        let tail = tr.end();
        if !tail.is_empty() {
            write_chunk(writer, &tail)?;
        }
    } else if !plain.is_empty() {
        let out = tr.body(&plain);
        write_chunk(writer, &out)?;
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
            Some("thinking") => {
                if let Some(items) = po.get("thinking").and_then(|i| i.as_array()) {
                    for it in items {
                        if let Some(t) = it.get("text").and_then(|t| t.as_str()) {
                            thinking.push_str(t);
                        }
                    }
                }
            }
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
    if stream {
        up.insert("stream".into(), json!(true));
        // 마지막 청크에 usage 를 싣게 한다 — message_delta 의 토큰 수에 쓴다
        up.insert("stream_options".into(), json!({ "include_usage": true }));
    }
    up.insert("metadata".into(), json!({ "call_source": "vibe_code" }));

    Some(ClaudeReq {
        upstream: serde_json::to_vec(&Value::Object(up)).ok()?,
        stream,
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
                    Some("thinking") => {
                        let mut s = String::new();
                        if let Some(items) = p.get("thinking").and_then(Value::as_array) {
                            for it in items {
                                if let Some(t) = vstr(it, "text") {
                                    s.push_str(t);
                                }
                            }
                        }
                        if !s.is_empty() {
                            out.push(("thinking", s));
                        }
                    }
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
    for (kind, text) in content_parts(msg.get("content").unwrap_or(&Value::Null)) {
        push_block(&mut content, kind, &text);
    }
    let mut has_tool = false;
    if let Some(tcs) = msg.get("tool_calls").and_then(Value::as_array) {
        for tc in tcs {
            has_tool = true;
            let f = tc.get("function");
            content.push(json!({
                "type": "tool_use",
                "id": vstr(tc, "id").unwrap_or("toolu_0"),
                "name": f.and_then(|f| vstr(f, "name")).unwrap_or(""),
                "input": f.and_then(|f| vstr(f, "arguments"))
                    .and_then(|a| serde_json::from_str::<Value>(a).ok())
                    .unwrap_or_else(|| json!({})),
            }));
        }
    }
    let (inp, out) = usage_pair(v.get("usage")).unwrap_or((0, None));
    let out_body = json!({
        "id": format!("msg_{}", vstr(&v, "id").unwrap_or("vibeproxy")),
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": content,
        "stop_reason": stop_reason(vstr(choice, "finish_reason"), has_tool),
        "stop_sequence": null,
        "usage": {
            "input_tokens": inp,
            "output_tokens": out.unwrap_or(0),
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        },
    });
    serde_json::to_vec(&out_body).ok()
}

/// Mistral SSE → Anthropic Messages SSE 상태 기계.
/// 들어오는 것: 업스트림 data: 한 줄. 내보내는 것: Anthropic 이벤트(event:/data: 쌍) 바이트.
struct ClaudeStream {
    model: String,
    input_tokens: u64,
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
                        "input_tokens": self.input_tokens,
                        "output_tokens": 0,
                        "cache_creation_input_tokens": 0,
                        "cache_read_input_tokens": 0,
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
                    "input_tokens": self.input_tokens,
                    "output_tokens": out_tokens,
                    "cache_creation_input_tokens": 0,
                    "cache_read_input_tokens": 0,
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
        }
        if let Some(choice) = v.get("choices").and_then(Value::as_array).and_then(|a| a.first()) {
            if let Some(delta) = choice.get("delta") {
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

/// 길이가 정해진 응답을 한 번에 쓴다(로컬 응답·변환이 끝난 본문·오류 변환용).
fn write_plain(
    w: &mut TcpStream,
    status: u16,
    reason: &str,
    ctype: &str,
    body: &[u8],
) -> std::io::Result<()> {
    w.write_all(
        format!(
            "HTTP/1.1 {} {}\r\ncontent-type: {}\r\ncontent-length: {}\r\n\r\n",
            status,
            reason,
            ctype,
            body.len()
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
    let compat = head.path.starts_with("/openai");
    let claude = head.path.starts_with("/claude");
    let path_only = head.path.split('?').next().unwrap_or(head.path.as_str());
    let mut up_path: &str = if compat {
        head.path.strip_prefix("/openai").unwrap_or("")
    } else if claude {
        head.path.strip_prefix("/claude").unwrap_or("")
    } else {
        head.path.as_str()
    };

    // /claude: Messages 요청을 번역한다. count_tokens 은 업스트림 호출 없이 로컬 추정으로.
    // 번역할 수 없는 본문은 업스트림 422 로 가기 전에 400 으로 돌려준다.
    let claude_req: Option<ClaudeReq> = if claude && head.method == "POST" {
        if path_only.ends_with("/messages/count_tokens") {
            let out = anthropic_count_tokens(body);
            write_plain(writer, 200, "OK", "application/json", &out)?;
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
                Some(r) => Some(r),
                None => {
                    let out = anthropic_error_body(
                        400,
                        b"vibe-proxy could not parse the Anthropic Messages request body",
                    );
                    write_plain(writer, 400, "Bad Request", "application/json", &out)?;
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
    if claude_req.is_some() {
        up_path = "/v1/chat/completions";
    }

    // 주입: POST + chat/completions + 비어있지 않은 본문
    // (/openai 호환 경로는 역주행 금지 필드 제거도 같이 한다;
    //  /claude 번역본에는 이미 metadata.call_source 가 들어 있다)
    let prepared_vec = if claude_req.is_none()
        && head.method == "POST"
        && head.path.contains("chat/completions")
        && !body.is_empty()
    {
        if compat {
            compat_prepare_body(body)
        } else {
            inject_metadata(body)
        }
    } else {
        None
    };
    let injected = prepared_vec.is_some() || claude_req.is_some();
    let send_body: &[u8] = claude_req
        .as_ref()
        .map(|r| r.upstream.as_slice())
        .unwrap_or_else(|| prepared_vec.as_deref().unwrap_or(body));

    let mut upstream_stream = connect_upstream(upstream)?;

    let mut req = Vec::with_capacity(1024 + send_body.len());
    req.extend_from_slice(
        format!("{} {} HTTP/1.1\r\n", head.method, up_path).as_bytes(),
    );
    for (k, v) in &head.headers {
        let lower = k.to_ascii_lowercase();
        if HOP_BY_HOP.contains(&lower.as_str()) {
            continue;
        }
        // Anthropic 전용 헤더는 업스트림에 보내지 않는다(x-api-key 는 아래서 Bearer 로 바꾼다)
        if claude && (lower.starts_with("anthropic-") || lower == "x-api-key") {
            continue;
        }
        req.extend_from_slice(format!("{}: {}\r\n", k, v).as_bytes());
    }
    // 클라이언트가 자기 키를 안 보냈을 때만 저장된 키를 넣어준다
    let mut has_auth = head
        .headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("authorization"));
    // Anthropic SDK 방식의 x-api-key 를 Bearer 로 옮긴다
    if claude && !has_auth {
        if let Some(k) = header_get(&head.headers, "x-api-key") {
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
    let (_scheme, host_port) = upstream
        .split_once("://")
        .map(|(s, r)| (s.to_string(), r.to_string()))
        .unwrap_or(("https".into(), upstream.to_string()));
    req.extend_from_slice(format!("Host: {}\r\n", host_port).as_bytes());
    req.extend_from_slice(format!("Content-Length: {}\r\n", send_body.len()).as_bytes());
    req.extend_from_slice(b"Accept-Encoding: identity\r\n");
    req.extend_from_slice(b"Connection: close\r\n");
    req.extend_from_slice(b"\r\n");
    req.extend_from_slice(send_body);
    upstream_stream.write_all(&req)?;
    upstream_stream.flush()?;

    // 응답: 상태줄 + 헤더 → 통과, 본문 → 청크 스트리밍
    let mut ureader = BufReader::with_capacity(16384, upstream_stream);
    let status_line = read_line_capped(&mut ureader, HEAD_CAP)?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(502);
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

    // /claude 오류: Anthropic 오류 형식으로 바꿔 길이가 정해진 본문으로 돌려준다
    if claude && status >= 400 {
        let raw = read_body_full(&mut ureader, ucl, uchunked)?;
        let out = anthropic_error_body(status, &raw);
        write_plain(writer, status, reason, "application/json", &out)?;
        eprintln!(
            "proxy {} {} -> {} bytes={} injected={} key={} compat=0 claude=1 {:?}ms",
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

    let mut out = format!("HTTP/1.1 {} {}\r\n", status, reason);
    for (k, v) in &uheaders {
        let lower = k.to_ascii_lowercase();
        if RESP_DROP.contains(&lower.as_str()) {
            continue;
        }
        out.push_str(&format!("{}: {}\r\n", k, v));
    }
    out.push_str("Transfer-Encoding: chunked\r\n\r\n");
    writer.write_all(out.as_bytes())?;

    let mut total: u64 = 0;
    let mut buf = vec![0u8; 16384];
    if compat {
        total = compat_relay(&mut ureader, ucl, uchunked, sse, writer, &mut OpenaiTransform)?;
    } else if let Some(cr) = claude_req {
        if cr.stream {
            total = compat_relay(&mut ureader, ucl, uchunked, true, writer, &mut ClaudeStream::new(&cr))?;
        } else {
            let raw = read_body_full(&mut ureader, ucl, uchunked)?;
            let out = openai_to_anthropic(&raw, &cr.model).unwrap_or(raw);
            write_chunk(writer, &out)?;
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
            write_chunk(writer, &buf[..n])?;
            total += n as u64;
            left -= n as u64;
        }
    } else if uchunked {
        loop {
            let szline = read_line_capped(&mut ureader, 1024)?;
            let sz = usize::from_str_radix(
                szline
                    .trim_end_matches(['\r', '\n'])
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim(),
                16,
            )
            .unwrap_or(0);
            if sz == 0 {
                loop {
                    let tl = read_line_capped(&mut ureader, 1024)?;
                    if tl.is_empty() || tl.trim_end_matches(['\r', '\n']).is_empty() {
                        break;
                    }
                }
                break;
            }
            let mut chunk = vec![0u8; sz];
            ureader.read_exact(&mut chunk)?;
            write_chunk(writer, &chunk)?;
            total += sz as u64;
            let _ = read_line_capped(&mut ureader, 16)?;
        }
    } else {
        loop {
            let n = ureader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            write_chunk(writer, &buf[..n])?;
            total += n as u64;
        }
    }
    writer.write_all(b"0\r\n\r\n")?;
    writer.flush()?;

    eprintln!(
        "proxy {} {} -> {} bytes={} injected={} key={} compat={} claude={} {:?}ms",
        head.method,
        head.path,
        status,
        total,
        injected as u8,
        key_injected as u8,
        compat as u8,
        claude as u8,
        started.elapsed().as_millis()
    );
    Ok(())
}

fn write_chunk(w: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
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
        assert_eq!(up["metadata"], json!({"call_source": "vibe_code"}));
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
}
