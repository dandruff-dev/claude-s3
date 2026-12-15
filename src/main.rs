mod s3;
mod wiggle;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock, Semaphore};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WigglePart {
    pub path: String,
    pub file_uuid: String,
    pub size: u64,
    pub offset: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectMeta {
    pub conv_uuid: String,
    pub path: String,
    pub file_uuid: String,
    #[serde(default)]
    pub parts: Vec<WigglePart>,
    pub filename: String,
    pub size: u64,
    pub content_type: String,
    pub etag: String,
    pub created_at: String,
}

#[derive(Default, Serialize, Deserialize)]
struct RegistryDisk {
    buckets: Vec<String>,
    objects: HashMap<String, ObjectMeta>,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub host: IpAddr,
    pub port: u16,
    pub data_dir: PathBuf,
    pub session_key: String,
    pub org_uuid: String,
    pub disable_chunking: bool,
    pub max_file_size_bytes: usize,
    pub chunk_size_bytes: usize,
    pub direct_threshold_bytes: usize,
    pub upstream_base_url: String,
    pub max_concurrent_uploads: usize,
    pub retry_base_delay_ms: u64,
}

pub struct AppState {
    pub session_key: String,
    pub org_uuid: String,
    pub upstream_base_url: String,
    pub registry_path: PathBuf,
    pub buckets: RwLock<HashSet<String>>,
    pub objects: RwLock<HashMap<String, ObjectMeta>>,
    pub persist_lock: Mutex<()>,
    pub http_client: reqwest::Client,
    pub upstream_semaphore: Arc<Semaphore>,
    pub disable_chunking: bool,
    pub max_file_size_bytes: usize,
    pub chunk_size_bytes: usize,
    pub direct_threshold_bytes: usize,
    pub retry_base_delay_ms: u64,
}

impl AppState {
    pub fn from_config(cfg: &Config) -> Result<Self, String> {
        fs::create_dir_all(&cfg.data_dir)
            .map_err(|e| format!("failed to create '{}': {e}", cfg.data_dir.display()))?;

        let registry_path = cfg.data_dir.join("s3-registry.json");
        let mut buckets = HashSet::from(["default".to_string()]);
        let mut objects = HashMap::new();

        if registry_path.exists() {
            match fs::read_to_string(&registry_path)
                .ok()
                .and_then(|s| serde_json::from_str::<RegistryDisk>(&s).ok())
            {
                Some(disk) => {
                    buckets.extend(disk.buckets);
                    objects.extend(disk.objects);
                }
                None => eprintln!(
                    "warn: ignoring unreadable registry '{}'",
                    registry_path.display()
                ),
            }
        }

        let mut client = reqwest::Client::builder()
            .pool_max_idle_per_host(32)
            .tcp_nodelay(true);
        if cfg.upstream_base_url.starts_with("https://") {
            client = client.local_address(Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)));
        }

        Ok(Self {
            session_key: cfg.session_key.clone(),
            org_uuid: cfg.org_uuid.clone(),
            upstream_base_url: cfg.upstream_base_url.clone(),
            registry_path,
            buckets: RwLock::new(buckets),
            objects: RwLock::new(objects),
            persist_lock: Mutex::new(()),
            http_client: client.build().map_err(|e| format!("http client: {e}"))?,
            upstream_semaphore: Arc::new(Semaphore::new(cfg.max_concurrent_uploads)),
            disable_chunking: cfg.disable_chunking,
            max_file_size_bytes: cfg.max_file_size_bytes,
            chunk_size_bytes: cfg.chunk_size_bytes,
            direct_threshold_bytes: cfg.direct_threshold_bytes,
            retry_base_delay_ms: cfg.retry_base_delay_ms,
        })
    }

    pub async fn persist(&self) {
        let _guard = self.persist_lock.lock().await;
        let disk = RegistryDisk {
            buckets: self.buckets.read().await.iter().cloned().collect(),
            objects: self.objects.read().await.clone(),
        };
        let Ok(json) = serde_json::to_string_pretty(&disk) else {
            return;
        };
        let tmp = self
            .registry_path
            .with_file_name(format!("s3-registry.json.tmp.{}", Uuid::new_v4()));
        if tokio::fs::write(&tmp, json).await.is_ok()
            && tokio::fs::rename(&tmp, &self.registry_path).await.is_err()
        {
            let _ = tokio::fs::remove_file(&tmp).await;
        }
    }
}

#[derive(Debug)]
enum ConfigOutcome {
    Run(Config),
    ExitZero(String),
}

fn help_text() -> String {
    format!(
        "claude-s3 {} - Unofficial S3 gateway over claude.ai (MIT, AS IS)

USAGE: claude-s3 [OPTIONS]

OPTIONS:
  -h, --help                  Show help
  -V, --version               Show version
      --host <IP>             Bind IP [env: S3_HOST] [default: 127.0.0.1]
      --port <PORT>           Port [env: S3_PORT] [default: 9000]
      --data-dir <PATH>       Registry dir [env: S3_DATA_DIR] [default: ./data]
      --env-file <PATH>       Env file [env: CLAUDE_ENV_FILE]
      --chunk-size-mb <MB>    Multipart chunk MiB [env: S3_CHUNK_SIZE_MB] [default: 450]
      --max-file-size-mb <MB> Max MiB if --disable-chunking [env: S3_MAX_FILE_SIZE_MB] [default: 450]
      --disable-chunking      Reject > max-file-size-mb [env: S3_DISABLE_CHUNKING]

REQUIRED ENV (.env / .env.local): CLAUDE_SESSION_KEY, CLAUDE_ORG_UUID
OTHER ENV: CLAUDE_BASE_URL, S3_DIRECT_THRESHOLD_MB, S3_MAX_CONCURRENCY",
        env!("CARGO_PKG_VERSION")
    )
}

fn parse_env(content: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for raw in content.lines() {
        let mut line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(s) = line.strip_prefix("export ") {
            line = s.trim_start();
        }
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let k = k.trim();
        if k.is_empty() {
            continue;
        }
        let v = v.trim();
        let val = if v.len() >= 2
            && ((v.starts_with('"') && v.ends_with('"'))
                || (v.starts_with('\'') && v.ends_with('\'')))
        {
            &v[1..v.len() - 1]
        } else {
            v
        };
        map.insert(k.to_string(), val.to_string());
    }
    map
}

fn parse_mb(name: &str, raw: &str) -> Result<usize, (i32, String)> {
    let mb: usize = raw
        .parse()
        .map_err(|_| (2, format!("invalid {name}: '{raw}'")))?;
    if mb == 0 {
        return Err((2, format!("{name} must be >= 1")));
    }
    mb.checked_mul(1024 * 1024)
        .ok_or_else(|| (2, format!("{name} overflows")))
}

fn load_config(
    args: &[String],
    env: impl Fn(&str) -> Option<String>,
) -> Result<ConfigOutcome, (i32, String)> {
    let (mut host_a, mut port_a, mut data_a, mut env_a, mut chunk_a, mut max_a, mut no_chunk) =
        (None, None, None, None, None, None, false);
    let next = |idx: &mut usize, f: &str| -> Result<String, (i32, String)> {
        *idx += 1;
        args.get(*idx)
            .cloned()
            .ok_or_else(|| (2, format!("{f} requires a value")))
    };

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(ConfigOutcome::ExitZero(help_text())),
            "-V" | "--version" => {
                return Ok(ConfigOutcome::ExitZero(format!(
                    "claude-s3 {}",
                    env!("CARGO_PKG_VERSION")
                )))
            }
            "--disable-chunking" => no_chunk = true,
            "--host" => host_a = Some(next(&mut i, "--host")?),
            "--port" => port_a = Some(next(&mut i, "--port")?),
            "--data-dir" => data_a = Some(PathBuf::from(next(&mut i, "--data-dir")?)),
            "--env-file" => env_a = Some(PathBuf::from(next(&mut i, "--env-file")?)),
            "--chunk-size-mb" => chunk_a = Some(next(&mut i, "--chunk-size-mb")?),
            "--max-file-size-mb" => max_a = Some(next(&mut i, "--max-file-size-mb")?),
            other => return Err((2, format!("unknown option '{other}'"))),
        }
        i += 1;
    }

    let mut file = HashMap::new();
    let explicit = env_a.or_else(|| {
        env("CLAUDE_ENV_FILE")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
    });
    if let Some(p) = explicit {
        let s = fs::read_to_string(&p)
            .map_err(|e| (1, format!("failed to read '{}': {e}", p.display())))?;
        file.extend(parse_env(&s));
    } else {
        for p in [Path::new(".env"), Path::new(".env.local")] {
            if let Ok(s) = fs::read_to_string(p) {
                file.extend(parse_env(&s));
            }
        }
    }

    let get = |k: &str| {
        env(k)
            .or_else(|| file.get(k).cloned())
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let session_key =
        get("CLAUDE_SESSION_KEY").ok_or_else(|| (1, "missing CLAUDE_SESSION_KEY".to_string()))?;
    let org_uuid =
        get("CLAUDE_ORG_UUID").ok_or_else(|| (1, "missing CLAUDE_ORG_UUID".to_string()))?;
    let host = host_a
        .or_else(|| get("S3_HOST"))
        .and_then(|s| s.parse().ok())
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let port: u16 = port_a
        .or_else(|| get("S3_PORT"))
        .unwrap_or_else(|| "9000".into())
        .parse()
        .map_err(|_| (2, "invalid S3_PORT".into()))?;
    let data_dir = data_a
        .or_else(|| get("S3_DATA_DIR").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("./data"));
    let disable_chunking = no_chunk
        || get("S3_DISABLE_CHUNKING")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
    let max_file_size_bytes = max_a
        .or_else(|| get("S3_MAX_FILE_SIZE_MB"))
        .map(|v| parse_mb("S3_MAX_FILE_SIZE_MB", &v))
        .transpose()?
        .unwrap_or(450 * 1024 * 1024);
    let chunk_size_bytes = chunk_a
        .or_else(|| get("S3_CHUNK_SIZE_MB"))
        .map(|v| parse_mb("S3_CHUNK_SIZE_MB", &v))
        .transpose()?
        .unwrap_or(450 * 1024 * 1024);
    let direct_threshold_bytes = get("S3_DIRECT_THRESHOLD_MB")
        .map(|v| parse_mb("S3_DIRECT_THRESHOLD_MB", &v))
        .transpose()?
        .unwrap_or(30 * 1024 * 1024);
    let upstream_base_url = get("CLAUDE_BASE_URL")
        .unwrap_or_else(|| "https://claude.ai".into())
        .trim_end_matches('/')
        .to_string();
    let max_concurrent_uploads = get("S3_MAX_CONCURRENCY")
        .map(|v| {
            v.parse::<usize>()
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| (2, "S3_MAX_CONCURRENCY must be >= 1".into()))
        })
        .transpose()?
        .unwrap_or(14);

    Ok(ConfigOutcome::Run(Config {
        host,
        port,
        data_dir,
        session_key,
        org_uuid,
        disable_chunking,
        max_file_size_bytes,
        chunk_size_bytes,
        direct_threshold_bytes,
        upstream_base_url,
        max_concurrent_uploads,
        retry_base_delay_ms: 500,
    }))
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let cfg = match load_config(&args, |k| std::env::var(k).ok()) {
        Ok(ConfigOutcome::ExitZero(text)) => {
            println!("{text}");
            return ExitCode::SUCCESS;
        }
        Ok(ConfigOutcome::Run(c)) => c,
        Err((code, msg)) => {
            eprintln!("error: {msg}");
            return ExitCode::from(code as u8);
        }
    };

    let state = match AppState::from_config(&cfg) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };

    let addr = SocketAddr::from((cfg.host, cfg.port));
    let listener = match tokio::net::TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("error: bind {addr}: {e}");
            return ExitCode::FAILURE;
        }
    };

    eprintln!("claude-s3 listening on http://{addr}");
    if let Err(e) = axum::serve(listener, s3::router(state)).await {
        eprintln!("error: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Bytes,
        extract::{Path as AxPath, Query, State as AxState},
        http::{header, HeaderMap, StatusCode},
        response::{IntoResponse, Response},
        routing::{delete, get, post},
        Json, Router,
    };
    use tokio::net::TcpListener;

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn unit_cli_range_and_xml() {
        assert!(matches!(
            load_config(&["claude-s3".into(), "--help".into()], |_| None).unwrap(),
            ConfigOutcome::ExitZero(_)
        ));
        assert_eq!(
            load_config(&["claude-s3".into(), "--bad".into()], |_| None)
                .unwrap_err()
                .0,
            2
        );

        assert_eq!(
            s3::parse_range(Some("bytes=90-"), 100),
            s3::RangeSpec::Valid(90, 99)
        );
        assert_eq!(
            s3::parse_range(Some("bytes=-0"), 100),
            s3::RangeSpec::Unsatisfiable
        );
        assert_eq!(
            s3::parse_range(Some("bytes=0-0"), 0),
            s3::RangeSpec::Unsatisfiable
        );
        assert_eq!(
            s3::format_http_date(1_767_225_600),
            "Thu, 01 Jan 2026 00:00:00 GMT"
        );

        let parts = vec![
            WigglePart {
                path: "p0".into(),
                file_uuid: "0".into(),
                size: 100,
                offset: 0,
            },
            WigglePart {
                path: "z".into(),
                file_uuid: "z".into(),
                size: 0,
                offset: 100,
            },
            WigglePart {
                path: "p1".into(),
                file_uuid: "1".into(),
                size: 100,
                offset: 100,
            },
        ];
        assert_eq!(
            s3::slice_parts(&parts, 50, 129),
            vec![("p0".into(), 50, 99), ("p1".into(), 0, 29)]
        );
    }

    #[derive(Default)]
    struct Mock {
        convs: usize,
        deleted: usize,
        seen_429: bool,
        files: HashMap<String, Vec<u8>>,
        pending: HashMap<String, String>,
    }

    #[derive(Deserialize)]
    struct ConvReq {
        uuid: String,
    }
    #[derive(Deserialize)]
    struct PrepReq {
        files: Vec<PrepFile>,
    }
    #[derive(Deserialize)]
    struct PrepFile {
        name: String,
    }
    #[derive(Deserialize)]
    struct DlQuery {
        path: String,
    }

    fn mp(headers: &HeaderMap, body: &[u8]) -> HashMap<String, (Option<String>, Vec<u8>)> {
        let ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap();
        let delim = format!(
            "--{}",
            ct.split("boundary=").nth(1).unwrap().trim_matches('"')
        )
        .into_bytes();
        let (mut out, mut pos) = (HashMap::new(), 0);
        while let Some(rel) = body[pos..]
            .windows(delim.len())
            .position(|w| w == delim.as_slice())
        {
            let start = pos + rel + delim.len();
            if body[start..].starts_with(b"--") {
                break;
            }
            let s = if body[start..].starts_with(b"\r\n") {
                start + 2
            } else {
                start
            };
            let Some(hend) = body[s..].windows(4).position(|w| w == b"\r\n\r\n") else {
                break;
            };
            let hdr = std::str::from_utf8(&body[s..s + hend]).unwrap();
            let ds = s + hend + 4;
            let next = body[ds..]
                .windows(delim.len())
                .position(|w| w == delim.as_slice())
                .unwrap();
            let de = if body[..ds + next].ends_with(b"\r\n") {
                ds + next - 2
            } else {
                ds + next
            };
            let name = hdr
                .split("name=\"")
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap()
                .to_string();
            let fname = hdr
                .split("filename=\"")
                .nth(1)
                .and_then(|x| x.split('"').next())
                .map(ToString::to_string);
            out.insert(name, (fname, body[ds..de].to_vec()));
            pos = ds + next;
        }
        out
    }

    async fn mk(
        AxState(m): AxState<Arc<std::sync::Mutex<Mock>>>,
        Json(b): Json<ConvReq>,
    ) -> Response {
        m.lock().unwrap().convs += 1;
        (StatusCode::OK, Json(serde_json::json!({ "uuid": b.uuid }))).into_response()
    }
    async fn rm(AxState(m): AxState<Arc<std::sync::Mutex<Mock>>>) -> StatusCode {
        m.lock().unwrap().deleted += 1;
        StatusCode::NO_CONTENT
    }
    async fn up(
        AxState(m): AxState<Arc<std::sync::Mutex<Mock>>>,
        AxPath((_, c)): AxPath<(String, String)>,
        h: HeaderMap,
        body: Bytes,
    ) -> Response {
        let (fname_opt, data) = mp(&h, &body).remove("file").unwrap();
        let fname = fname_opt.unwrap_or_default();
        if fname.contains("force413") {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        if fname.contains("retry429") {
            let mut g = m.lock().unwrap();
            if !g.seen_429 {
                g.seen_429 = true;
                return StatusCode::TOO_MANY_REQUESTS.into_response();
            }
        }
        let path = format!("/mnt/user-data/uploads/{fname}");
        m.lock().unwrap().files.insert(format!("{c}/{path}"), data);
        (
            StatusCode::OK,
            Json(serde_json::json!({ "path": path, "file_uuid": Uuid::new_v4().to_string() })),
        )
            .into_response()
    }
    async fn prep(
        AxState(m): AxState<Arc<std::sync::Mutex<Mock>>>,
        AxPath((_, c)): AxPath<(String, String)>,
        Json(r): Json<PrepReq>,
    ) -> Response {
        let fid = Uuid::new_v4().to_string();
        let rel = format!("/uploads/{fid}-{}", r.files[0].name);
        m.lock().unwrap().pending.insert(rel.clone(), c);
        (StatusCode::OK, Json(serde_json::json!({ "uploads": [{ "file_uuid": fid, "filesystem_id": "fs", "path": rel }] }))).into_response()
    }
    async fn cf(
        AxState(m): AxState<Arc<std::sync::Mutex<Mock>>>,
        h: HeaderMap,
        body: Bytes,
    ) -> Response {
        let mut parts = mp(&h, &body);
        let val: serde_json::Value =
            serde_json::from_slice(&parts.remove("params").unwrap().1).unwrap();
        let rel = val["path"].as_str().unwrap().to_string();
        let data = parts.remove("file").unwrap().1;
        let mut g = m.lock().unwrap();
        let c = g.pending.remove(&rel).unwrap();
        g.files.insert(format!("{c}//mnt/user-data{rel}"), data);
        (StatusCode::OK, Json(serde_json::json!({ "ok": true }))).into_response()
    }
    async fn dl(
        AxState(m): AxState<Arc<std::sync::Mutex<Mock>>>,
        AxPath((_, c)): AxPath<(String, String)>,
        Query(q): Query<DlQuery>,
        h: HeaderMap,
    ) -> Response {
        if q.path.contains("challenge") {
            return (
                StatusCode::FORBIDDEN,
                [(header::CONTENT_TYPE, "text/html")],
                "<html>cf</html>",
            )
                .into_response();
        }
        let Some(data) = m
            .lock()
            .unwrap()
            .files
            .get(&format!("{c}/{}", q.path))
            .cloned()
        else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if let Some(r) = h.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            let (s, e) = r.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
            let (s, e): (usize, usize) = (s.parse().unwrap(), e.parse().unwrap());
            return (
                StatusCode::PARTIAL_CONTENT,
                [(
                    header::CONTENT_RANGE,
                    format!("bytes {s}-{e}/{}", data.len()),
                )],
                data[s..=e].to_vec(),
            )
                .into_response();
        }
        (StatusCode::OK, data).into_response()
    }

    #[tokio::test]
    async fn gateway_e2e() {
        let dir = TempDir(std::env::temp_dir().join(format!("cs3-t-{}", Uuid::new_v4())));
        fs::create_dir_all(&dir.0).unwrap();
        let ms = Arc::new(std::sync::Mutex::new(Mock::default()));
        let mr = Router::new()
            .route("/api/organizations/:org/chat_conversations", post(mk))
            .route(
                "/api/organizations/:org/chat_conversations/:conv",
                delete(rm),
            )
            .route(
                "/api/organizations/:org/conversations/:conv/wiggle/upload-file",
                post(up),
            )
            .route(
                "/api/organizations/:org/conversations/:conv/files/prepare-upload",
                post(prep),
            )
            .route("/v1/filestore/fs/createFile", post(cf))
            .route(
                "/api/organizations/:org/conversations/:conv/wiggle/download-file",
                get(dl),
            )
            .with_state(ms.clone());
        let ml = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ma = ml.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(ml, mr).await.unwrap() });

        let mut cfg = Config {
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 0,
            data_dir: dir.0.clone(),
            session_key: "sk".into(),
            org_uuid: "org".into(),
            disable_chunking: false,
            max_file_size_bytes: 100,
            chunk_size_bytes: 100,
            direct_threshold_bytes: 64,
            upstream_base_url: format!("http://{ma}"),
            max_concurrent_uploads: 4,
            retry_base_delay_ms: 10,
        };
        let gl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", gl.local_addr().unwrap());
        let st = Arc::new(AppState::from_config(&cfg).unwrap());
        tokio::spawn(async move { axum::serve(gl, s3::router(st)).await.unwrap() });

        let c = reqwest::Client::new();
        assert_eq!(
            c.put(format!("{base}/a/empty"))
                .body(Vec::<u8>::new())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(ms.lock().unwrap().convs, 0);

        let data: Vec<u8> = (0..250u32).map(|i| (i % 251) as u8).collect();
        let put = c
            .put(format!("{base}/b/dir/m.bin"))
            .body(data.clone())
            .send()
            .await
            .unwrap();
        assert!(put
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .ends_with("-3\""));
        let r = c
            .get(format!("{base}/b/dir/m.bin"))
            .header(header::RANGE, "bytes=50-220")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(r.bytes().await.unwrap().as_ref(), &data[50..=220]);

        let exact = vec![0x5a; 200];
        assert_eq!(
            c.put(format!("{base}/b/exact.bin"))
                .body(exact.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            c.get(format!("{base}/b/exact.bin"))
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            exact.as_slice()
        );

        assert_eq!(
            c.put(format!("{base}/b/force413.bin"))
                .body(b"hi".to_vec())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            c.put(format!("{base}/b/retry429.bin"))
                .body(b"hi".to_vec())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(ms.lock().unwrap().seen_429);

        c.put(format!("{base}/b/challenge.bin"))
            .body(b"x".to_vec())
            .send()
            .await
            .unwrap();
        if let Ok(resp) = c.get(format!("{base}/b/challenge.bin")).send().await {
            assert!(resp.bytes().await.is_err());
        }

        assert_eq!(
            c.delete(format!("{base}/b/dir/m.bin"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NO_CONTENT
        );
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        assert_eq!(ms.lock().unwrap().deleted, 1);
        assert!(AppState::from_config(&cfg)
            .unwrap()
            .objects
            .read()
            .await
            .contains_key("b/exact.bin"));

        cfg.disable_chunking = true;
        cfg.max_file_size_bytes = 50;
        let gl2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base2 = format!("http://{}", gl2.local_addr().unwrap());
        let st2 = Arc::new(AppState::from_config(&cfg).unwrap());
        tokio::spawn(async move { axum::serve(gl2, s3::router(st2)).await.unwrap() });
        let big = c
            .put(format!("{base2}/b/big.bin"))
            .body(vec![1u8; 51])
            .send()
            .await
            .unwrap();
        assert_eq!(big.status(), StatusCode::BAD_REQUEST);
        assert!(big
            .text()
            .await
            .unwrap()
            .contains("<Code>EntityTooLarge</Code>"));
    }
}
