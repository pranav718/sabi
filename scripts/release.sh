#!/bin/sh
set -eu

REPO_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$REPO_ROOT"

OUT_DIR="${OUT_DIR:-dist}"
TARGETS="${TARGETS:-linux/amd64 linux/arm64 darwin/amd64 darwin/arm64}"

NL=$(printf '\n_')
NL=${NL%_}

if [ -z "${VERSION:-}" ]; then
    VERSION=$(git describe --tags --always --dirty 2>/dev/null || echo dev)
fi
if [ -z "${COMMIT:-}" ]; then
    COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo none)
fi

EPOCH_SET=0
if [ -n "${SOURCE_DATE_EPOCH:-}" ]; then
    EPOCH="$SOURCE_DATE_EPOCH"
    EPOCH_SET=1
else
    if EPOCH=$(git show -s --format=%ct HEAD 2>/dev/null) && [ -n "$EPOCH" ]; then
        EPOCH_SET=1
    else
        EPOCH=0
    fi
fi

case "$EPOCH" in
    *"$NL"*|''|*[!0-9]*)
        echo "invalid SOURCE_DATE_EPOCH: $EPOCH" >&2
        exit 1
        ;;
esac

format_epoch_iso() {
    date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ
}

format_epoch_touch() {
    date -u -r "$1" +%Y%m%d%H%M.%S 2>/dev/null || date -u -d "@$1" +%Y%m%d%H%M.%S
}

if [ -z "${DATE:-}" ]; then
    if [ "$EPOCH_SET" -eq 1 ]; then
        DATE=$(format_epoch_iso "$EPOCH")
    else
        DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    fi
fi

validate_meta() {
    name="$1"
    val="$2"
    if [ -z "$val" ]; then
        echo "invalid ${name}: empty" >&2
        exit 1
    fi
    case "$val" in
        *"$NL"*)
            echo "invalid ${name}: newlines are not allowed" >&2
            exit 1
            ;;
        *'"'*|*\\*|*"'"*)
            echo "invalid ${name}: quotes and backslashes are not allowed" >&2
            exit 1
            ;;
    esac
    if printf '%s' "$val" | LC_ALL=C grep -q '[[:cntrl:][:space:]]'; then
        echo "invalid ${name}: whitespace or control characters are not allowed" >&2
        exit 1
    fi
}

validate_meta VERSION "$VERSION"
case "$VERSION" in
    */*)
        echo "invalid VERSION: slashes are not allowed" >&2
        exit 1
        ;;
esac
validate_meta COMMIT "$COMMIT"
validate_meta DATE "$DATE"

case "$TARGETS" in
    *"$NL"*)
        echo "invalid TARGETS: newlines are not allowed" >&2
        exit 1
        ;;
esac

if command -v sha256sum >/dev/null 2>&1; then
    HASH_CMD="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
    HASH_CMD="shasum -a 256"
else
    echo "missing sha256sum or shasum" >&2
    exit 1
fi

sha256_file() {
    hash_out=$($HASH_CMD "$1")
    hash_val=$(printf '%s\n' "$hash_out" | awk 'NR == 1 {print $1}')
    case "$hash_val" in
        [0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F])
            printf '%s\n' "$hash_val" | tr 'A-F' 'a-f'
            ;;
        *)
            echo "failed to compute valid sha256 for $1" >&2
            return 1
            ;;
    esac
}

json_escape() {
    printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'
}

file_size_bytes() {
    raw_sz=$(wc -c < "$1")
    sz=$(printf '%s' "$raw_sz" | tr -d '[:space:]')
    case "$sz" in
        ''|*[!0-9]*)
            echo "failed to measure size of $1" >&2
            return 1
            ;;
    esac
    printf '%s' "$sz"
}

if tar --version 2>&1 | grep -qi "GNU tar"; then
    TAR_FLAVOR="gnu"
else
    TAR_FLAVOR="bsd"
fi

TOUCH_TS=$(format_epoch_touch "$EPOCH")
LDFLAGS="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${DATE}"

mkdir -p "$OUT_DIR"
OUT_ABS=$(CDPATH= cd -- "$OUT_DIR" && pwd)

TMP_DIR=$(mktemp -d "${TMPDIR:-/tmp}/sabi-release.XXXXXX")
trap 'rm -rf "$TMP_DIR"' EXIT HUP INT TERM

NORMALIZED_TARGETS=$(printf '%s' "$TARGETS" | tr ',' ' ')
if [ -z "$(printf '%s' "$NORMALIZED_TARGETS" | tr -d '[:space:]')" ]; then
    echo "TARGETS must not be empty" >&2
    exit 1
fi
if printf '%s' "$NORMALIZED_TARGETS" | LC_ALL=C grep -q '[[:cntrl:]]'; then
    echo "invalid TARGETS: control characters are not allowed" >&2
    exit 1
fi

STAGED_OUT="$TMP_DIR/out"
mkdir -p "$STAGED_OUT"

SUMS_TMP="$TMP_DIR/SHA256SUMS"
SUMS_SORTED="$TMP_DIR/SHA256SUMS.sorted"
SIZES_TMP="$TMP_DIR/release-sizes.json"
ENTRIES_TMP="$TMP_DIR/entries"
ENTRIES_SORTED="$TMP_DIR/entries.sorted"
: > "$SUMS_TMP"
: > "$ENTRIES_TMP"

SEEN_TARGETS=" "
for target in $NORMALIZED_TARGETS; do
    os=${target%/*}
    arch=${target#*/}
    if [ -z "$os" ] || [ -z "$arch" ] || [ "$os" = "$target" ]; then
        echo "invalid target (expected os/arch): $target" >&2
        exit 1
    fi
    case "$os/$arch" in
        *[!a-zA-Z0-9_/-]*)
            echo "invalid target characters: $target" >&2
            exit 1
            ;;
    esac
    case "$SEEN_TARGETS" in
        *" ${os}/${arch} "*)
            echo "duplicate target: ${os}/${arch}" >&2
            exit 1
            ;;
    esac
    SEEN_TARGETS="${SEEN_TARGETS}${os}/${arch} "
done

for target in $NORMALIZED_TARGETS; do
    os=${target%/*}
    arch=${target#*/}

    stage="$TMP_DIR/stage_${os}_${arch}"
    mkdir -p "$stage"
    bin_path="$stage/sabi"

    echo "building ${os}/${arch} (${VERSION})"
    CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" go build \
        -trimpath \
        -buildvcs=false \
        -ldflags "$LDFLAGS" \
        -o "$bin_path" \
        ./cmd/sabi

    chmod 0755 "$bin_path"
    TZ=UTC touch -t "$TOUCH_TS" "$bin_path"

    archive_name="sabi_${VERSION}_${os}_${arch}.tar.gz"
    tar_path="$stage/sabi.tar"
    staged_archive="$STAGED_OUT/$archive_name"

    if [ "$TAR_FLAVOR" = "gnu" ]; then
        tar -C "$stage" \
            --sort=name \
            --owner=0 \
            --group=0 \
            --numeric-owner \
            --format=ustar \
            -cf "$tar_path" sabi
    else
        COPYFILE_DISABLE=1 tar -C "$stage" \
            --uid 0 \
            --gid 0 \
            --uname "" \
            --gname "" \
            --format ustar \
            -cf "$tar_path" sabi
    fi

    gzip -n -c "$tar_path" > "$staged_archive"
    rm -f "$tar_path"

    installed_bytes=$(file_size_bytes "$bin_path")
    download_bytes=$(file_size_bytes "$staged_archive")
    digest=$(sha256_file "$staged_archive")

    printf '%s  %s\n' "$digest" "$archive_name" >> "$SUMS_TMP"
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$os" "$arch" "$archive_name" "$digest" "$download_bytes" "$installed_bytes" >> "$ENTRIES_TMP"
done

LC_ALL=C sort -k2 "$SUMS_TMP" > "$SUMS_SORTED"
LC_ALL=C sort -t "$(printf '\t')" -k3 "$ENTRIES_TMP" > "$ENTRIES_SORTED"

{
    printf '{\n'
    printf '  "version": "%s",\n' "$(json_escape "$VERSION")"
    printf '  "commit": "%s",\n' "$(json_escape "$COMMIT")"
    printf '  "date": "%s",\n' "$(json_escape "$DATE")"
    printf '  "artifacts": [\n'
    first=1
    while IFS="$(printf '\t')" read -r os arch archive_name digest download_bytes installed_bytes; do
        if [ "$first" -eq 0 ]; then
            printf ',\n'
        fi
        first=0
        printf '    {\n'
        printf '      "os": "%s",\n' "$(json_escape "$os")"
        printf '      "arch": "%s",\n' "$(json_escape "$arch")"
        printf '      "archive": "%s",\n' "$(json_escape "$archive_name")"
        printf '      "sha256": "%s",\n' "$(json_escape "$digest")"
        printf '      "download_bytes": %s,\n' "$download_bytes"
        printf '      "installed_bytes": %s\n' "$installed_bytes"
        printf '    }'
    done < "$ENTRIES_SORTED"
    printf '\n  ]\n'
    printf '}\n'
} > "$SIZES_TMP"

# All targets succeeded; publish staged archives and manifests together.
while IFS="$(printf '\t')" read -r _os _arch archive_name _digest _dl _inst; do
    mv "$STAGED_OUT/$archive_name" "$OUT_ABS/$archive_name"
done < "$ENTRIES_SORTED"
mv "$SUMS_SORTED" "$OUT_ABS/SHA256SUMS"
mv "$SIZES_TMP" "$OUT_ABS/release-sizes.json"
echo "wrote release artifacts to $OUT_ABS"
