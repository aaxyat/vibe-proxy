//! vibe-proxy — api.mistral.ai 로컬 리버스 프록시
//!
//! chat/completions POST 본문에 metadata.call_source = "vibe_code" 를 주입해
//! Mistral 플랜 사용량이 월 $15 API 크레딧 대신 월 $150 Vibe & Studio 할당량에서
//! 차감되게 한다(2026-11-30 실측 기준, 비공식 동작 — README 참고).
//!
//! 설계(메모리 최적화): std 동기 소켓 + rustls + serde_json. 비동기 런타임 없음.
//! 스레드-per-접속(스택 256KB), 업스트림은 요청마다 새 연결, 응답은 청크 스트리밍.
//! idle systemd 메모리 ≈ 0.4MB.
//!
//! 명령:
//!   vibe-proxy run [--host H] [--port P]   프록시 실행(기본 동작)
//!   vibe-proxy install [--host H] [--port P] [--no-start]
//!                                          systemd user 서비스로 설치+시작
//!   vibe-proxy on / off / status           서비스 켜기·끄기·상태
//!   vibe-proxy login [--key KEY]           Vibe API 키 저장(클라이언트가 키를
//!                                          안 보낼 때 프록시가 대신 넣음)
//!   vibe-proxy uninstall [--purge]        서비스 제거(--purge면 키도 삭제)
//!   vibe-proxy help / version

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const VERSION: &str = env!("CARGO_PKG_VERSION");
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
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("run") => run_proxy(if args.is_empty() { &[] } else { &args[1..] }),
        Some("install") => cmd_install(&args[1..]),
        Some("uninstall") => cmd_uninstall(&args[1..]),
        Some("on") => cmd_on(),
        Some("off") => cmd_off(),
        Some("status") => cmd_status(),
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

USAGE
    vibe-proxy run    [--host HOST] [--port PORT]   run the proxy (default)
    vibe-proxy install [--host HOST] [--port PORT] [--no-start]
                                                    install as a systemd user service
    vibe-proxy on | off | status                    service control
    vibe-proxy login [--key KEY]                    store your Vibe API key
    vibe-proxy uninstall [--purge]                  remove the service (and key)

ENV
    PORT                 listen port (default 8788)
    VIBE_PROXY_HOST      bind address (default 127.0.0.1)
    VIBE_PROXY_UPSTREAM  upstream origin (default https://api.mistral.ai)
    VIBE_PROXY_KEY_FILE  key file (default ~/.config/vibe-proxy/key)",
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

fn has_flag(args: &[String], name: &str) -> bool {
    args.iter().any(|a| a == name)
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

fn cmd_install(args: &[String]) {
    let host = flag_value(args, "--host").unwrap_or_else(|| "127.0.0.1".into());
    let port = flag_value(args, "--port").unwrap_or_else(|| "8788".into());
    let no_start = has_flag(args, "--no-start");

    let exe = binary_path();
    let unit = format!(
        "[Unit]\nDescription=vibe-proxy — route Mistral API usage to your Vibe & Studio quota\nAfter=network-online.target\n\n[Service]\nExecStart={} run\nEnvironment=VIBE_PROXY_HOST={}\nEnvironment=PORT={}\nRestart=always\nRestartSec=3\n\n[Install]\nWantedBy=default.target\n",
        exe.display(),
        host,
        port
    );
    let dir = unit_path().parent().unwrap().to_path_buf();
    if let Err(e) = std::fs::create_dir_all(&dir) {
        eprintln!("failed to create {}: {}", dir.display(), e);
        std::process::exit(1);
    }
    if let Err(e) = std::fs::write(unit_path(), unit) {
        eprintln!("failed to write {}: {}", unit_path().display(), e);
        std::process::exit(1);
    }
    let _ = std::fs::create_dir_all(config_dir());
    println!("✓ unit written: {}", unit_path().display());

    if systemctl(&["--user", "daemon-reload"]).is_none() {
        eprintln!("systemctl not available — start manually: vibe-proxy run");
        std::process::exit(1);
    }
    let _ = systemctl(&["--user", "enable", SERVICE_NAME]);
    if no_start {
        println!("✓ service enabled (start later with: vibe-proxy on)");
    } else {
        let _ = systemctl(&["--user", "restart", SERVICE_NAME]);
        println!("✓ service installed and started (vibe-proxy status)");
    }
    println!();
    println!("next: vibe-proxy login   # store your Vibe API key");
    println!(
        "tip: to keep it running across reboots without being logged in,\n     run: loginctl enable-linger $USER"
    );
}

fn cmd_uninstall(args: &[String]) {
    let _ = systemctl(&["--user", "disable", "--now", SERVICE_NAME]);
    let _ = systemctl(&["--user", "daemon-reload"]);
    let _ = std::fs::remove_file(unit_path());
    println!("✓ service removed");
    if has_flag(args, "--purge") {
        let _ = std::fs::remove_dir_all(config_dir());
        println!("✓ stored key and config removed");
        // 바이너리 자체도 제거(스크립트 설치 사용자의 완전한 제거)
        if let Ok(exe) = std::env::current_exe() {
            if std::fs::remove_file(&exe).is_ok() {
                println!("✓ binary removed ({})", exe.display());
            }
        }
    } else if key_file_path().exists() {
        println!("  (stored key kept — use --purge to delete it, the config dir and the binary too)");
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

fn cmd_status() {
    let active = matches!(
        systemctl(&["--user", "is-active", SERVICE_NAME]),
        Some(o) if o.status.success()
    );
    println!("service : {}", if active { "active" } else { "inactive" });
    let port = std::env::var("PORT").unwrap_or_else(|_| "8788".into());
    let listening = TcpStream::connect(("127.0.0.1", port.parse::<u16>().unwrap_or(8788)))
        .map(|_| true)
        .unwrap_or(false);
    println!("listen  : {}", if listening { format!("127.0.0.1:{}", port) } else { "—".to_string() });
    println!(
        "key     : {}",
        if key_file_path().exists() { "configured" } else { "not set (vibe-proxy login)" }
    );
    println!("upstream: {}", std::env::var("VIBE_PROXY_UPSTREAM").unwrap_or_else(|_| "https://api.mistral.ai".into()));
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

fn forward_one(
    head: &RequestHead,
    body: &[u8],
    upstream: &str,
    writer: &mut TcpStream,
) -> std::io::Result<()> {
    let started = std::time::Instant::now();

    // 주입: POST + chat/completions + 비어있지 않은 본문
    let injected_vec = if head.method == "POST"
        && head.path.contains("chat/completions")
        && !body.is_empty()
    {
        inject_metadata(body)
    } else {
        None
    };
    let injected = injected_vec.is_some();
    let send_body: &[u8] = injected_vec.as_deref().unwrap_or(body);

    let mut upstream_stream = connect_upstream(upstream)?;

    let mut req = Vec::with_capacity(1024 + send_body.len());
    req.extend_from_slice(
        format!("{} {} HTTP/1.1\r\n", head.method, head.path).as_bytes(),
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
    if let Some(cl) = ucl {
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
        "proxy {} {} -> {} bytes={} injected={} key={} {:?}ms",
        head.method,
        head.path,
        status,
        total,
        injected as u8,
        key_injected as u8,
        started.elapsed().as_millis()
    );
    Ok(())
}

fn write_chunk(w: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
    w.write_all(format!("{:x}\r\n", data.len()).as_bytes())?;
    w.write_all(data)?;
    w.write_all(b"\r\n")
}
