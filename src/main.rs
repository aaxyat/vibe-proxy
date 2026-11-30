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
env      PORT · VIBE_PROXY_HOST · VIBE_PROXY_UPSTREAM · VIBE_PROXY_KEY_FILE",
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

/// /openai 호환 경로의 응답 릴레이.
/// SSE 라면 줄 단위로 변환해 흘려보내고, 아니면 본문 전체를 모아 한 번에 변환한다.
fn compat_relay<R: BufRead>(
    ureader: &mut R,
    ucl: Option<u64>,
    uchunked: bool,
    sse: bool,
    writer: &mut TcpStream,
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
                let out = transform_sse_line(&l);
                write_chunk(writer, &out)?;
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
            let out = transform_sse_line(&line);
            write_chunk(writer, &out)?;
        }
    } else if !plain.is_empty() {
        let out = match transform_json_body(&plain) {
            Some(v) => v,
            None => plain,
        };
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

fn forward_one(
    head: &RequestHead,
    body: &[u8],
    upstream: &str,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    let started = std::time::Instant::now();

    // 호환 경로: /openai/v1/... → 업스트림엔 /v1/... 로 보내고,
    // 응답의 content 파트 배열을 표준 문자열로 재구성해 돌려준다.
    let compat = head.path.starts_with("/openai");
    let up_path: &str = if compat {
        head.path.strip_prefix("/openai").unwrap_or("")
    } else {
        head.path.as_str()
    };

    // 주입: POST + chat/completions + 비어있지 않은 본문
    // (/openai 호환 경로는 역주행 금지 필드 제거도 같이 한다)
    let prepared_vec = if head.method == "POST"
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
    let injected = prepared_vec.is_some();
    let send_body: &[u8] = prepared_vec.as_deref().unwrap_or(body);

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
        req.extend_from_slice(format!("{}: {}\r\n", k, v).as_bytes());
    }
    // 클라이언트가 자기 키를 안 보냈을 때만 저장된 키를 넣어준다
    let has_auth = head
        .headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("authorization"));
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
    let sse = header_get(&uheaders, "content-type")
        .map(|v| v.to_ascii_lowercase().contains("text/event-stream"))
        .unwrap_or(false);
    if compat {
        total = compat_relay(&mut ureader, ucl, uchunked, sse, writer)?;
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
        "proxy {} {} -> {} bytes={} injected={} key={} compat={} {:?}ms",
        head.method,
        head.path,
        status,
        total,
        injected as u8,
        key_injected as u8,
        compat as u8,
        started.elapsed().as_millis()
    );
    Ok(())
}

fn write_chunk(w: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
    w.write_all(format!("{:x}\r\n", data.len()).as_bytes())?;
    w.write_all(data)?;
    w.write_all(b"\r\n")
}
