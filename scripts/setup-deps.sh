#!/usr/bin/env bash
# Fetches everything pg-failover needs into $HOME without root:
#   Go toolchain   -> ~/go-sdk/go
#   PostgreSQL 16  -> ~/pgbin   (apt download + dpkg -x; no install, no sudo)
#   etcd           -> ~/etcd-bin
# Idempotent: skips anything already present.
set -euo pipefail

GO_VERSION="${GO_VERSION:-1.27.4}"
ETCD_VERSION="${ETCD_VERSION:-v3.6.16}"
PG_MAJOR="${PG_MAJOR:-16}"

if [ ! -x "$HOME/go-sdk/go/bin/go" ]; then
  echo "== go $GO_VERSION"
  mkdir -p "$HOME/go-sdk"
  curl -fsSL "https://go.dev/dl/go${GO_VERSION}.linux-amd64.tar.gz" | tar -xz -C "$HOME/go-sdk"
fi

if [ ! -x "$HOME/pgbin/usr/lib/postgresql/$PG_MAJOR/bin/postgres" ]; then
  echo "== postgresql-$PG_MAJOR (apt download, no root)"
  tmp=$(mktemp -d)
  (cd "$tmp" && apt-get download "postgresql-$PG_MAJOR" "postgresql-client-$PG_MAJOR" libpq5 >/dev/null)
  mkdir -p "$HOME/pgbin"
  for d in "$tmp"/*.deb; do dpkg -x "$d" "$HOME/pgbin"; done
  rm -rf "$tmp"
fi

if [ ! -x "$HOME/etcd-bin/etcd" ]; then
  echo "== etcd $ETCD_VERSION"
  mkdir -p "$HOME/etcd-bin"
  curl -fsSL "https://github.com/etcd-io/etcd/releases/download/${ETCD_VERSION}/etcd-${ETCD_VERSION}-linux-amd64.tar.gz" \
    | tar -xz -C "$HOME/etcd-bin" --strip-components=1
fi

"$HOME/go-sdk/go/bin/go" version
LD_LIBRARY_PATH="$HOME/pgbin/usr/lib/x86_64-linux-gnu" "$HOME/pgbin/usr/lib/postgresql/$PG_MAJOR/bin/postgres" --version
"$HOME/etcd-bin/etcd" --version | head -1
