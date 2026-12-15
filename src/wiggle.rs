use std::fmt::Write as _;
use std::future::Future;

use bytes::Bytes;
use reqwest::multipart::{Form, Part};
use reqwest::{header, Body, RequestBuilder, Response, StatusCode};
use serde::Deserialize;
use tokio::time::{sleep, Duration};
use uuid::Uuid;

use crate::AppState;

const CHROME_UA: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36";
const MAX_ATTEMPTS: usize = 5;

#[derive(Clone, Debug, Deserialize)]
pub struct WiggleUploadResp {
    pub path: String,
    pub file_uuid: String,
}

#[derive(Deserialize)]
struct CreateConvResp {
    uuid: String,
}

#[derive(Deserialize)]
struct PrepItem {
    file_uuid: String,
    filesystem_id: String,
    path: String,
}

#[derive(Deserialize)]
struct PrepResp {
    uploads: Vec<PrepItem>,
}

fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn claude_headers(state: &AppState, builder: RequestBuilder) -> RequestBuilder {
    builder
        .header(header::COOKIE, format!("sessionKey={}", state.session_key))
        .header(header::USER_AGENT, CHROME_UA)
        .header(header::REFERER, format!("{}/new", state.upstream_base_url))
}

fn file_part(data: Bytes, filename: &str, content_type: &str) -> Part {
    let len = data.len() as u64;
    let base =
        Part::stream_with_length(Body::from(data.clone()), len).file_name(filename.to_string());
    base.mime_str(content_type).unwrap_or_else(|_| {
        Part::stream_with_length(Body::from(data), len).file_name(filename.to_string())
    })
}

async fn send_with_retry<F, Fut>(
    state: &AppState,
    label: &str,
    mut mk: F,
) -> Result<Response, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Response, reqwest::Error>>,
{
    let mut delay = state.retry_base_delay_ms;
    for attempt in 1..=MAX_ATTEMPTS {
        let _permit = state
            .upstream_semaphore
            .acquire()
            .await
            .map_err(|e| e.to_string())?;
        match mk().await {
            Ok(r) if r.status().is_success() || r.status() == StatusCode::PAYLOAD_TOO_LARGE => {
                return Ok(r)
            }
            Ok(r)
                if (r.status() == StatusCode::TOO_MANY_REQUESTS
                    || r.status() == StatusCode::FORBIDDEN
                    || r.status().is_server_error())
                    && attempt < MAX_ATTEMPTS =>
            {
                drop(_permit);
                sleep(Duration::from_millis(delay)).await;
                delay *= 2;
            }
            Ok(r) => {
                let st = r.status();
                let err = r.text().await.unwrap_or_default();
                return Err(format!("{label} error {st}: {err}"));
            }
            Err(_) if attempt < MAX_ATTEMPTS => {
                drop(_permit);
                sleep(Duration::from_millis(delay)).await;
                delay *= 2;
            }
            Err(e) => return Err(format!("{label} network error: {e}")),
        }
    }
    unreachable!()
}

pub fn spawn_cleanup(state: &AppState, conv_uuid: String) {
    if conv_uuid.is_empty() {
        return;
    }
    let url = format!(
        "{}/api/organizations/{}/chat_conversations/{}",
        state.upstream_base_url, state.org_uuid, conv_uuid
    );
    let req = claude_headers(state, state.http_client.delete(&url));
    tokio::spawn(async move {
        if let Err(e) = req.send().await {
            eprintln!("warn: cleanup failed for {conv_uuid}: {e}");
        }
    });
}

pub async fn create_container(state: &AppState, name: &str) -> Result<String, String> {
    let conv_uuid = Uuid::new_v4().to_string();
    let url = format!(
        "{}/api/organizations/{}/chat_conversations",
        state.upstream_base_url, state.org_uuid
    );
    let res = claude_headers(state, state.http_client.post(&url))
        .json(&serde_json::json!({ "uuid": conv_uuid, "name": format!("claude-s3-{name}") }))
        .send()
        .await
        .map_err(|e| format!("conversation network error: {e}"))?;

    if !res.status().is_success() {
        let st = res.status();
        let err = res.text().await.unwrap_or_default();
        return Err(format!("conversation creation failed ({st}): {err}"));
    }
    res.json::<CreateConvResp>()
        .await
        .map(|r| r.uuid)
        .map_err(|e| format!("conversation parse error: {e}"))
}

async fn upload_filestore(
    state: &AppState,
    conv_uuid: &str,
    data: Bytes,
    part_name: &str,
    content_type: &str,
) -> Result<WiggleUploadResp, String> {
    let prep_url = format!(
        "{}/api/organizations/{}/conversations/{}/files/prepare-upload",
        state.upstream_base_url, state.org_uuid, conv_uuid
    );
    let prep_body = serde_json::json!({
        "files": [{ "name": part_name, "media_type": content_type, "size_bytes_hint": data.len() }]
    });

    let prep_resp = send_with_retry(state, "prepare-upload", || {
        claude_headers(state, state.http_client.post(&prep_url))
            .json(&prep_body)
            .send()
    })
    .await?;

    if prep_resp.status() == StatusCode::PAYLOAD_TOO_LARGE {
        return Err("prepare-upload rejected payload with 413".into());
    }
    let mut prep: PrepResp = prep_resp
        .json()
        .await
        .map_err(|e| format!("prepare-upload parse error: {e}"))?;
    if prep.uploads.is_empty() {
        return Err("prepare-upload returned empty uploads".into());
    }
    let item = prep.uploads.remove(0);

    let params = serde_json::json!({
        "filesystem_id": item.filesystem_id,
        "path": item.path,
        "media_type": content_type,
        "metadata": { "filename": part_name, "wiggle_upload": true },
        "overwrite_existing": true
    })
    .to_string();

    let create_url = format!("{}/v1/filestore/fs/createFile", state.upstream_base_url);
    let fs_resp = send_with_retry(state, "createFile", || {
        let form = Form::new()
            .part(
                "params",
                Part::text(params.clone())
                    .mime_str("application/json")
                    .unwrap(),
            )
            .part("file", file_part(data.clone(), part_name, content_type));
        claude_headers(state, state.http_client.post(&create_url))
            .header("x-organization-uuid", &state.org_uuid)
            .multipart(form)
            .send()
    })
    .await?;

    if !fs_resp.status().is_success() {
        return Err(format!("createFile failed ({})", fs_resp.status()));
    }
    let path = if item.path.starts_with("/mnt/user-data") {
        item.path
    } else {
        format!("/mnt/user-data{}", item.path)
    };
    Ok(WiggleUploadResp {
        path,
        file_uuid: item.file_uuid,
    })
}

pub async fn upload_part(
    state: &AppState,
    conv_uuid: &str,
    data: Bytes,
    part_name: &str,
    content_type: &str,
) -> Result<WiggleUploadResp, String> {
    if data.len() > state.direct_threshold_bytes {
        return upload_filestore(state, conv_uuid, data, part_name, content_type).await;
    }

    let url = format!(
        "{}/api/organizations/{}/conversations/{}/wiggle/upload-file",
        state.upstream_base_url, state.org_uuid, conv_uuid
    );
    let resp = send_with_retry(state, "wiggle upload", || {
        let form = Form::new().part("file", file_part(data.clone(), part_name, content_type));
        claude_headers(state, state.http_client.post(&url))
            .multipart(form)
            .send()
    })
    .await?;

    if resp.status() == StatusCode::PAYLOAD_TOO_LARGE {
        return upload_filestore(state, conv_uuid, data, part_name, content_type).await;
    }
    resp.json::<WiggleUploadResp>()
        .await
        .map_err(|e| format!("wiggle upload parse error: {e}"))
}

pub async fn download_part(
    state: &AppState,
    conv_uuid: &str,
    part_path: &str,
    start: u64,
    end: u64,
) -> Result<Response, std::io::Error> {
    let url = format!(
        "{}/api/organizations/{}/conversations/{}/wiggle/download-file?path={}",
        state.upstream_base_url,
        state.org_uuid,
        conv_uuid,
        percent_encode(part_path)
    );
    let resp = claude_headers(state, state.http_client.get(&url))
        .header(header::RANGE, format!("bytes={start}-{end}"))
        .send()
        .await
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::ConnectionReset, e.to_string()))?;

    let st = resp.status();
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if ct.contains("text/html")
        || st == StatusCode::FORBIDDEN
        || (!st.is_success() && st != StatusCode::PARTIAL_CONTENT)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            format!("upstream abort ({st})"),
        ));
    }
    Ok(resp)
}
