<p align="center">
  <img src=".github/logo.svg" width="68" height="68" alt="claude-s3">
</p>

<h1 align="center">claude-s3</h1>
<p align="center">
  <b>S3-compatible object gateway over claude.ai's sandbox.</b><br>
  <sub>Single Rust binary · Zero API keys · Streams past 450 MiB</sub>
</p>

---

> **Unofficial.** Not affiliated with or endorsed by Anthropic.
> Drives undocumented `claude.ai` Wiggle and filestore endpoints using your own browser session; upstream limits, routes, or Cloudflare checks can break at any time.
> Provided **AS IS** with no warranty or liability ([MIT](LICENSE)). You assume all risk for account actions, data loss, and Terms of Service compliance. Do not store important data here.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/dandruff-dev/claude-s3/main/install.sh | sh
```

Windows: `irm https://raw.githubusercontent.com/dandruff-dev/claude-s3/main/install.ps1 | iex` · Source: `cargo build --release --locked`

## Run

```sh
cp .env.example .env    # set CLAUDE_SESSION_KEY and CLAUDE_ORG_UUID
./target/release/claude-s3
```

Flags/env (`claude-s3 --help`): `--host` (`S3_HOST`, `127.0.0.1`), `--port` (`S3_PORT`, `9000`), `--data-dir` (`S3_DATA_DIR`, `./data`), `--chunk-size-mb` (`S3_CHUNK_SIZE_MB`, `450`), `--max-file-size-mb` (`S3_MAX_FILE_SIZE_MB`, `450`), `--disable-chunking`.

Routes: `GET /`, `HEAD/PUT/DELETE /:bucket`, `GET /:bucket?prefix=`, `HEAD/GET/PUT/DELETE /:bucket/*key` (`Range` `206`/`416`). Parts `<= 30 MiB` use `/wiggle/upload-file` (`413` fallback); larger parts up to `450 MiB` use `prepare-upload` + `createFile`; larger streams split sequentially per conversation.

## Limitations

- **No auth:** binds `127.0.0.1` only; never expose publicly without an authenticating proxy.
- **Local index:** `<data-dir>/s3-registry.json` is the sole index; losing it or deleting upstream conversations breaks objects.
- **Aborted writes:** killed uploads (`SIGKILL`/drop) can orphan parts upstream.
- **RAM:** buffers up to `--chunk-size-mb` per active part.
- **Subset of S3:** no SigV4, pre-signed URLs, S3 multipart APIs, ACLs, or >1000-key pagination.

## Test

```sh
cargo test --locked
```

Runs against a local mock server on `127.0.0.1`; never touches `claude.ai`. [MIT License](LICENSE).
