#!/bin/sh
set -eu

REPO="pranav718/sabi"
BINARY_NAME="sabi"

OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m)

case "$OS" in
    linux|darwin)
        ;;
    *)
        echo "unsupported operating system: $OS" >&2
        exit 1
        ;;
esac

case "$ARCH" in
    x86_64|amd64)
        ARCH="amd64"
        ;;
    arm64|aarch64)
        ARCH="arm64"
        ;;
    *)
        echo "unsupported architecture: $ARCH" >&2
        exit 1
        ;;
esac

if ! command -v curl >/dev/null 2>&1; then
    echo "curl is required to install sabi" >&2
    exit 1
fi
if ! command -v tar >/dev/null 2>&1; then
    echo "tar is required to install sabi" >&2
    exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
    sha256_file() { sha256sum "$1" | awk 'NR == 1 {print $1}'; }
elif command -v shasum >/dev/null 2>&1; then
    sha256_file() { shasum -a 256 "$1" | awk 'NR == 1 {print $1}'; }
else
    echo "sha256sum or shasum is required to verify the download" >&2
    exit 1
fi

VERSION="${SABI_VERSION:-}"
if [ -z "$VERSION" ]; then
    VERSION=$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" \
        | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' \
        | head -n 1)
    if [ -z "$VERSION" ]; then
        echo "could not resolve latest release tag for ${REPO} (set SABI_VERSION=vX.Y.Z to pin)" >&2
        exit 1
    fi
fi

ARCHIVE="sabi_${VERSION}_${OS}_${ARCH}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"

TMP_DIR=$(mktemp -d "${TMPDIR:-/tmp}/sabi-install.XXXXXX")
trap 'rm -rf "$TMP_DIR"' EXIT HUP INT TERM

echo "downloading ${ARCHIVE}..."
curl -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMP_DIR}/${ARCHIVE}"
curl -fsSL "${BASE_URL}/SHA256SUMS" -o "${TMP_DIR}/SHA256SUMS"

EXPECTED=$(awk -v f="$ARCHIVE" '$2 == f {print $1}' "${TMP_DIR}/SHA256SUMS" | head -n 1)
if [ -z "$EXPECTED" ]; then
    echo "checksum entry for ${ARCHIVE} not found in SHA256SUMS" >&2
    exit 1
fi
ACTUAL=$(sha256_file "${TMP_DIR}/${ARCHIVE}")
if [ "$ACTUAL" != "$EXPECTED" ]; then
    echo "checksum mismatch for ${ARCHIVE}: expected ${EXPECTED}, got ${ACTUAL}" >&2
    exit 1
fi

tar -xzf "${TMP_DIR}/${ARCHIVE}" -C "$TMP_DIR" "$BINARY_NAME"
chmod 0755 "${TMP_DIR}/${BINARY_NAME}"

INSTALL_DIR="${INSTALL_DIR:-}"
if [ -z "$INSTALL_DIR" ]; then
    if [ -d "/usr/local/bin" ] && [ -w "/usr/local/bin" ]; then
        INSTALL_DIR="/usr/local/bin"
    else
        INSTALL_DIR="${HOME}/.local/bin"
    fi
fi

mkdir -p "$INSTALL_DIR"
mv "${TMP_DIR}/${BINARY_NAME}" "${INSTALL_DIR}/${BINARY_NAME}"

echo "installed sabi to ${INSTALL_DIR}/${BINARY_NAME}"
"${INSTALL_DIR}/${BINARY_NAME}" version

case ":${PATH}:" in
    *":${INSTALL_DIR}:"*)
        ;;
    *)
        echo "note: add ${INSTALL_DIR} to your PATH to run 'sabi' directly"
        ;;
esac

echo "try it in 3 seconds: sabi demo"
