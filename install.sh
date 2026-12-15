#!/bin/sh
# Install claude-s3 from GitHub releases with SHA-256 verification.
set -eu

REPO="dandruff-dev/claude-s3"
INSTALL_DIR="${CLAUDE_S3_INSTALL_DIR:-$HOME/.local/bin}"
BASE_URL="${CLAUDE_S3_BASE_URL:-}"

say() { printf '%s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }
have() { command -v "$1" >/dev/null 2>&1; }

fetch() {
  if have curl; then
    curl -fsSL "$1" -o "$2" || die "could not download $1"
  elif have wget; then
    wget -q "$1" -O "$2" || die "could not download $1"
  else
    die "need curl or wget"
  fi
}

detect_target() {
  case "$(uname -s)" in
    Linux) os="unknown-linux-gnu" ;;
    Darwin) os="apple-darwin" ;;
    *) die "unsupported OS (use install.ps1 on Windows)" ;;
  esac
  case "$(uname -m)" in
    x86_64 | amd64) arch="x86_64" ;;
    aarch64 | arm64) arch="aarch64" ;;
    *) die "unsupported arch; build with: cargo install --git https://github.com/$REPO" ;;
  esac
  printf '%s-%s' "$arch" "$os"
}

latest_version() {
  have curl || die "set CLAUDE_S3_VERSION when curl is unavailable"
  final=$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest") ||
    die "could not reach github.com"
  tag=${final##*/}
  case "$tag" in
    v*) printf '%s' "$tag" ;;
    *) die "no release found at https://github.com/$REPO/releases" ;;
  esac
}

sha256_of() {
  if have sha256sum; then
    sha256sum "$1" | awk '{print $1}'
  elif have shasum; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    die "need sha256sum or shasum"
  fi
}

target=$(detect_target)
version="${CLAUDE_S3_VERSION:-$(latest_version)}"
archive="claude-s3-${version}-${target}.tar.gz"
base="${BASE_URL:-https://github.com/$REPO/releases/download/$version}"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

say "Installing claude-s3 $version ($target)"
fetch "$base/$archive" "$tmp/$archive"
fetch "$base/SHA256SUMS" "$tmp/SHA256SUMS"

expected=$(awk -v f="$archive" '{ n=$2; sub(/^\*/,"",n); sub(/\r$/,"",n); if(n==f) print $1 }' "$tmp/SHA256SUMS")
[ -n "$expected" ] || die "no checksum for $archive"
[ "$expected" = "$(sha256_of "$tmp/$archive")" ] || die "checksum mismatch for $archive"

tar xzf "$tmp/$archive" -C "$tmp"
mkdir -p "$INSTALL_DIR"
install -m 755 "$tmp/claude-s3-${version}-${target}/claude-s3" "$INSTALL_DIR/claude-s3"
say "Installed to $INSTALL_DIR/claude-s3"
