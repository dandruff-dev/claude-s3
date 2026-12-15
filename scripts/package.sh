#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "usage: $0 <tag> <target-triple> <tar.gz|zip>" >&2
  exit 2
fi

NAME="claude-s3-${1}-${2}"
BIN="target/release/claude-s3"
[ -f "${BIN}.exe" ] && BIN="${BIN}.exe"

rm -rf "dist/${NAME}"
mkdir -p "dist/${NAME}"
cp "$BIN" LICENSE README.md "dist/${NAME}/"

cd dist
if [ "$3" = zip ]; then
  7z a "${NAME}.zip" "${NAME}" > /dev/null
else
  tar czf "${NAME}.tar.gz" "${NAME}"
fi
rm -rf "${NAME}"
