use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Path as AxumPath, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, head},
    Router,
};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use md5::{Digest, Md5};
use serde::Deserialize;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::{wiggle, AppState, ObjectMeta, WigglePart};

#[derive(Deserialize)]
pub struct ListQuery {
    #[serde(default)]
    prefix: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeSpec {
    None,
    Valid(u64, u64),
    Unsatisfiable,
}

struct RxStream(mpsc::Receiver<Result<Bytes, std::io::Error>>);

impl Stream for RxStream {
    type Item = Result<Bytes, std::io::Error>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(list_buckets))
        .route(
            "/:bucket",
            head(head_bucket)
                .get(get_bucket)
                .put(put_bucket)
                .delete(delete_bucket),
        )
        .route(
            "/:bucket/*key",
            head(head_object)
                .get(get_object)
                .put(put_object)
                .delete(delete_object),
        )
        .layer(DefaultBodyLimit::disable())
        .layer(middleware::from_fn(cors))
        .with_state(state)
}

async fn cors(req: Request, next: Next) -> Response {
    let mut resp = if req.method() == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(req).await
    };
    let h = resp.headers_mut();
    h.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("*"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("*"),
    );
    resp
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn xml_res(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/xml")], body).into_response()
}

fn s3_err(code: &str, msg: &str, res: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{}</Code><Message>{}</Message><Resource>{}</Resource><RequestId>{}</RequestId></Error>",
        xml_escape(code), xml_escape(msg), xml_escape(res), Uuid::new_v4()
    )
}

fn internal_err(state: &AppState, conv: Option<String>, key: &str, err: &str) -> Response {
    if let Some(c) = conv {
        wiggle::spawn_cleanup(state, c);
    }
    xml_res(
        StatusCode::INTERNAL_SERVER_ERROR,
        s3_err("InternalError", err, key),
    )
}

fn hdr_val(raw: &str, fallback: &'static str) -> HeaderValue {
    HeaderValue::from_str(raw).unwrap_or_else(|_| HeaderValue::from_static(fallback))
}

fn unix_to_utc(secs: u64) -> (i64, u32, u32, u32, u32, u32, u32) {
    let days = (secs / 86_400) as i64;
    let rem = (secs % 86_400) as u32;
    let wd = ((days + 4).rem_euclid(7)) as u32;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = (yoe as i64) + era * 400 + if m <= 2 { 1 } else { 0 };
    (
        y,
        m as u32,
        d as u32,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60,
        wd,
    )
}

pub fn format_http_date(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (y, m, d, hh, mm, ss, wd) = unix_to_utc(secs);
    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        DAYS[wd as usize],
        d,
        MONS[(m - 1) as usize],
        y,
        hh,
        mm,
        ss
    )
}

fn now_iso8601() -> (String, u64) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let (y, m, d, hh, mm, ss, _) = unix_to_utc(secs);
    (
        format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.000Z"),
        secs,
    )
}

fn iso_to_http_date(iso: &str) -> Option<String> {
    if iso.len() < 19 || !iso.is_ascii() {
        return None;
    }
    let (y, m, d): (i64, i64, i64) = (
        iso[0..4].parse().ok()?,
        iso[5..7].parse().ok()?,
        iso[8..10].parse().ok()?,
    );
    let (hh, mm, ss): (u64, u64, u64) = (
        iso[11..13].parse().ok()?,
        iso[14..16].parse().ok()?,
        iso[17..19].parse().ok()?,
    );
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh > 23 || mm > 59 || ss > 59 {
        return None;
    }
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let days =
        u64::try_from(era * 146_097 + (yoe * 365 + yoe / 4 - yoe / 100 + doy) - 719_468).ok()?;
    Some(format_http_date(days * 86_400 + hh * 3600 + mm * 60 + ss))
}

fn object_headers(meta: &ObjectMeta, len: u64, range: Option<(u64, u64)>) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        hdr_val(&meta.content_type, "application/octet-stream"),
    );
    h.insert(header::CONTENT_LENGTH, hdr_val(&len.to_string(), "0"));
    h.insert(header::ETAG, hdr_val(&format!("\"{}\"", meta.etag), "\"\""));
    let last_mod = iso_to_http_date(&meta.created_at).unwrap_or_else(|| meta.created_at.clone());
    h.insert(
        header::LAST_MODIFIED,
        hdr_val(&last_mod, "Thu, 01 Jan 1970 00:00:00 GMT"),
    );
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Some((s, e)) = range {
        h.insert(
            header::CONTENT_RANGE,
            hdr_val(&format!("bytes {s}-{e}/{}", meta.size), "bytes */0"),
        );
    }
    h
}

pub fn parse_range(hdr: Option<&str>, total: u64) -> RangeSpec {
    let Some(raw) = hdr else {
        return RangeSpec::None;
    };
    let Some(spec) = raw.trim().strip_prefix("bytes=") else {
        return RangeSpec::Unsatisfiable;
    };
    if spec.contains(',') || total == 0 {
        return RangeSpec::Unsatisfiable;
    }
    let Some((a, b)) = spec.split_once('-') else {
        return RangeSpec::Unsatisfiable;
    };
    if b.contains('-') {
        return RangeSpec::Unsatisfiable;
    }
    if a.is_empty() {
        let Ok(suf) = b.parse::<u64>() else {
            return RangeSpec::Unsatisfiable;
        };
        return if suf == 0 {
            RangeSpec::Unsatisfiable
        } else {
            RangeSpec::Valid(total.saturating_sub(suf), total - 1)
        };
    }
    let Ok(s) = a.parse::<u64>() else {
        return RangeSpec::Unsatisfiable;
    };
    let e = if b.is_empty() {
        total - 1
    } else if let Ok(v) = b.parse::<u64>() {
        v
    } else {
        return RangeSpec::Unsatisfiable;
    };
    if s < total && s <= e {
        RangeSpec::Valid(s, e.min(total - 1))
    } else {
        RangeSpec::Unsatisfiable
    }
}

pub fn slice_parts(parts: &[WigglePart], req_start: u64, req_end: u64) -> Vec<(String, u64, u64)> {
    parts
        .iter()
        .filter_map(|p| {
            if p.size == 0 {
                return None;
            }
            let (ps, pe) = (p.offset, p.offset + p.size - 1);
            if pe < req_start || ps > req_end {
                return None;
            }
            Some((
                p.path.clone(),
                req_start.saturating_sub(ps),
                if req_end < pe {
                    req_end - ps
                } else {
                    p.size - 1
                },
            ))
        })
        .collect()
}

pub fn list_bucket_xml(
    bucket: &str,
    prefix: &str,
    objects: &HashMap<String, ObjectMeta>,
) -> String {
    let bp = format!("{bucket}/");
    let mut entries: Vec<(&str, &ObjectMeta)> = objects
        .iter()
        .filter_map(|(fk, m)| {
            fk.strip_prefix(&bp)
                .filter(|k| k.starts_with(prefix))
                .map(|k| (k, m))
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(b.0));

    let contents: String = entries
        .iter()
        .map(|(k, m)| {
            format!(
                "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>\"{}\"</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                xml_escape(k), xml_escape(&m.created_at), xml_escape(&m.etag), m.size
            )
        })
        .collect();

    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{}</ListBucketResult>",
        xml_escape(bucket), xml_escape(prefix), entries.len(), contents
    )
}

async fn list_buckets(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let mut buckets: Vec<String> = st.buckets.read().await.iter().cloned().collect();
    buckets.sort();
    let b_xml: String = buckets
        .iter()
        .map(|b| format!("<Bucket><Name>{}</Name><CreationDate>2026-01-01T00:00:00.000Z</CreationDate></Bucket>", xml_escape(b)))
        .collect();
    xml_res(
        StatusCode::OK,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Owner><ID>claude-s3</ID><DisplayName>claude-s3</DisplayName></Owner><Buckets>{b_xml}</Buckets></ListAllMyBucketsResult>"
        ),
    )
}

async fn head_bucket(State(st): State<Arc<AppState>>, AxumPath(b): AxumPath<String>) -> Response {
    if st.buckets.read().await.contains(&b) {
        StatusCode::OK.into_response()
    } else {
        xml_res(
            StatusCode::NOT_FOUND,
            s3_err("NoSuchBucket", "Bucket not found", &b),
        )
    }
}

async fn get_bucket(
    State(st): State<Arc<AppState>>,
    AxumPath(b): AxumPath<String>,
    Query(q): Query<ListQuery>,
) -> impl IntoResponse {
    xml_res(
        StatusCode::OK,
        list_bucket_xml(&b, &q.prefix, &*st.objects.read().await),
    )
}

async fn put_bucket(
    State(st): State<Arc<AppState>>,
    AxumPath(b): AxumPath<String>,
) -> impl IntoResponse {
    st.buckets.write().await.insert(b);
    st.persist().await;
    StatusCode::OK
}

async fn delete_bucket(
    State(st): State<Arc<AppState>>,
    AxumPath(b): AxumPath<String>,
) -> impl IntoResponse {
    st.buckets.write().await.remove(&b);
    st.persist().await;
    StatusCode::NO_CONTENT
}

async fn head_object(
    State(st): State<Arc<AppState>>,
    AxumPath((b, k)): AxumPath<(String, String)>,
) -> Response {
    let fk = format!("{b}/{k}");
    if let Some(m) = st.objects.read().await.get(&fk) {
        (StatusCode::OK, object_headers(m, m.size, None)).into_response()
    } else {
        xml_res(
            StatusCode::NOT_FOUND,
            s3_err("NoSuchKey", "Key not found", &fk),
        )
    }
}

async fn delete_object(
    State(st): State<Arc<AppState>>,
    AxumPath((b, k)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    let removed = st.objects.write().await.remove(&format!("{b}/{k}"));
    if let Some(m) = removed {
        st.persist().await;
        wiggle::spawn_cleanup(&st, m.conv_uuid);
    }
    StatusCode::NO_CONTENT
}

async fn ensure_conv(
    st: &AppState,
    conv: &mut Option<String>,
    name: &str,
) -> Result<String, String> {
    if let Some(id) = conv {
        return Ok(id.clone());
    }
    let id = wiggle::create_container(st, name).await?;
    *conv = Some(id.clone());
    Ok(id)
}

async fn put_object(
    State(st): State<Arc<AppState>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    let filename = Path::new(&key)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "file.bin".into());

    if st.disable_chunking {
        if let Some(cl) = headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
        {
            if cl > st.max_file_size_bytes as u64 {
                return xml_res(
                    StatusCode::BAD_REQUEST,
                    s3_err("EntityTooLarge", "Exceeds max direct size", &key),
                );
            }
        }
    }

    let mut stream = body.into_data_stream();
    let mut buf = Vec::with_capacity(1024 * 1024);
    let mut parts = Vec::new();
    let (mut total, mut uploaded, mut part_idx) = (0u64, 0u64, 0usize);
    let mut hasher = Md5::new();
    let mut conv: Option<String> = None;

    while let Some(res) = stream.next().await {
        let chunk = match res {
            Ok(c) => c,
            Err(e) => {
                if let Some(c) = conv {
                    wiggle::spawn_cleanup(&st, c);
                }
                return xml_res(
                    StatusCode::BAD_REQUEST,
                    s3_err("IncompleteBody", &e.to_string(), &key),
                );
            }
        };
        hasher.update(&chunk);
        total += chunk.len() as u64;

        if st.disable_chunking && total > st.max_file_size_bytes as u64 {
            if let Some(c) = conv {
                wiggle::spawn_cleanup(&st, c);
            }
            return xml_res(
                StatusCode::BAD_REQUEST,
                s3_err("EntityTooLarge", "Exceeds max direct size", &key),
            );
        }

        buf.extend_from_slice(&chunk);
        while !st.disable_chunking && buf.len() >= st.chunk_size_bytes {
            let cid = match ensure_conv(&st, &mut conv, &filename).await {
                Ok(id) => id,
                Err(e) => return internal_err(&st, conv, &key, &e),
            };
            let rest = buf.split_off(st.chunk_size_bytes);
            let data = std::mem::replace(&mut buf, rest);
            let len = data.len() as u64;
            let pname = format!("{filename}.part{part_idx}");
            part_idx += 1;
            let r = match wiggle::upload_part(&st, &cid, Bytes::from(data), &pname, &content_type)
                .await
            {
                Ok(r) => r,
                Err(e) => return internal_err(&st, conv, &key, &e),
            };
            parts.push(WigglePart {
                path: r.path,
                file_uuid: r.file_uuid,
                size: len,
                offset: uploaded,
            });
            uploaded += len;
        }
    }

    let (active_conv, etag) = if total == 0 {
        (String::new(), "d41d8cd98f00b204e9800998ecf8427e".into())
    } else {
        let cid = match ensure_conv(&st, &mut conv, &filename).await {
            Ok(id) => id,
            Err(e) => return internal_err(&st, conv, &key, &e),
        };
        if !buf.is_empty() {
            let pname = if parts.is_empty() {
                filename.clone()
            } else {
                format!("{filename}.part{part_idx}")
            };
            let len = buf.len() as u64;
            let r = match wiggle::upload_part(&st, &cid, Bytes::from(buf), &pname, &content_type)
                .await
            {
                Ok(r) => r,
                Err(e) => return internal_err(&st, Some(cid), &key, &e),
            };
            parts.push(WigglePart {
                path: r.path,
                file_uuid: r.file_uuid,
                size: len,
                offset: uploaded,
            });
        }
        let raw = hasher
            .finalize()
            .iter()
            .fold(String::with_capacity(32), |mut s, b| {
                let _ = write!(s, "{b:02x}");
                s
            });
        let etag = if parts.len() > 1 {
            format!("{raw}-{}", parts.len())
        } else {
            raw
        };
        (cid, etag)
    };

    let (created_at, _) = now_iso8601();
    let meta = ObjectMeta {
        conv_uuid: active_conv,
        path: parts.first().map(|p| p.path.clone()).unwrap_or_default(),
        file_uuid: parts
            .first()
            .map(|p| p.file_uuid.clone())
            .unwrap_or_default(),
        parts,
        filename,
        size: total,
        content_type,
        etag: etag.clone(),
        created_at,
    };

    st.buckets.write().await.insert(bucket.clone());
    st.objects
        .write()
        .await
        .insert(format!("{bucket}/{key}"), meta);
    st.persist().await;

    let mut rh = HeaderMap::new();
    rh.insert(header::ETAG, hdr_val(&format!("\"{etag}\""), "\"\""));
    rh.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
    (StatusCode::OK, rh).into_response()
}

async fn get_object(
    State(st): State<Arc<AppState>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let fk = format!("{bucket}/{key}");
    let Some(meta) = st.objects.read().await.get(&fk).cloned() else {
        return xml_res(
            StatusCode::NOT_FOUND,
            s3_err("NoSuchKey", "Key not found", &fk),
        );
    };

    let (is_range, rs, re) = match parse_range(
        headers.get(header::RANGE).and_then(|v| v.to_str().ok()),
        meta.size,
    ) {
        RangeSpec::Unsatisfiable => {
            let mut eh = HeaderMap::new();
            eh.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/xml"),
            );
            eh.insert(
                header::CONTENT_RANGE,
                hdr_val(&format!("bytes */{}", meta.size), "bytes */0"),
            );
            return (
                StatusCode::RANGE_NOT_SATISFIABLE,
                eh,
                s3_err("InvalidRange", "Range not satisfiable", &fk),
            )
                .into_response();
        }
        RangeSpec::Valid(s, e) => (true, s, e),
        RangeSpec::None => {
            if meta.size == 0 {
                return (
                    StatusCode::OK,
                    object_headers(&meta, 0, None),
                    Body::empty(),
                )
                    .into_response();
            }
            (false, 0, meta.size - 1)
        }
    };

    let out_headers = object_headers(&meta, re - rs + 1, is_range.then_some((rs, re)));
    let status = if is_range {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let all_parts = if meta.parts.is_empty() {
        vec![WigglePart {
            path: meta.path.clone(),
            file_uuid: meta.file_uuid.clone(),
            size: meta.size,
            offset: 0,
        }]
    } else {
        meta.parts.clone()
    };

    let slices = slice_parts(&all_parts, rs, re);
    let conv_uuid = meta.conv_uuid.clone();
    let (tx, rx) = mpsc::channel(4);
    tokio::spawn(async move {
        for (path, start, end) in slices {
            let resp = match wiggle::download_part(&st, &conv_uuid, &path, start, end).await {
                Ok(r) => r,
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    return;
                }
            };
            let mut bs = resp.bytes_stream();
            while let Some(item) = bs.next().await {
                let mapped =
                    item.map_err(|e| std::io::Error::new(std::io::ErrorKind::ConnectionReset, e));
                let is_err = mapped.is_err();
                if tx.send(mapped).await.is_err() || is_err {
                    return;
                }
            }
        }
    });

    (status, out_headers, Body::from_stream(RxStream(rx))).into_response()
}
