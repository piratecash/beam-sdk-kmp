#!/usr/bin/env bash
# Stages SQLCipher + LibTomCrypt sources from the crate pinned in native/sqlcipher.lock into <dest>
# and prints the absolute <dest>. Only the verified crate is cached; <dest> is re-extracted from it
# on every run, so nothing edited in <dest> can reach the build.
set -euo pipefail

if [[ $# -ne 1 ]]; then
    echo "Usage: $0 <dest>" >&2
    exit 1
fi

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
lock_file="$repo_root/native/sqlcipher.lock"
cache_dir="$repo_root/.native-cache"
crate="$cache_dir/sqlcipher-src.crate"
# Without trailing slashes, so -L below sees a symlink as a symlink.
dest="$1"
while [[ "$dest" == */ && "$dest" != / ]]; do dest="${dest%/}"; done
marker=".beam-sdk-sqlcipher-staging"

if [[ -L "$dest" ]] || [[ -e "$dest" && ! -f "$dest/$marker" ]]; then
    echo "Refusing to replace $dest: it was not staged by this script" >&2
    exit 1
fi

version="$(sed -n 's/^version=//p' "$lock_file")"
url="$(sed -n 's/^url=//p' "$lock_file")"
expected="$(sed -n 's/^sha256=//p' "$lock_file")"
if [[ -z "$version" || -z "$url" || ! "$expected" =~ ^[0-9a-f]{64}$ ]]; then
    echo "Invalid SQLCipher lock file: $lock_file" >&2
    exit 1
fi

sha256() {
    if command -v sha256sum >/dev/null; then
        sha256sum "$1" | cut -d' ' -f1
    else
        shasum -a 256 "$1" | cut -d' ' -f1
    fi
}

mkdir -p "$cache_dir"
if [[ ! -f "$crate" || "$(sha256 "$crate")" != "$expected" ]]; then
    download="$(mktemp "$cache_dir/.sqlcipher-src.crate.XXXXXX")"
    trap 'rm -f "$download"' EXIT
    curl -fsSL --retry 3 -o "$download" "$url"
    actual="$(sha256 "$download")"
    if [[ "$actual" != "$expected" ]]; then
        echo "SQLCipher crate digest mismatch: expected $expected, actual $actual" >&2
        exit 1
    fi
    mv -f "$download" "$crate"
    trap - EXIT
fi

mkdir -p "$(dirname "$dest")"
staging="$(mktemp -d "$(dirname "$dest")/.sqlcipher-src.XXXXXX")"
trap 'rm -rf "$staging"' EXIT
tar -xmzf "$crate" -C "$staging"
sources="$staging/sqlcipher-src-$version/sqlcipher"
mkdir -p "$sources/include/sqlite"
cp "$sources/sqlite3.h" "$sources/include/sqlite/sqlite3.h"
printf '%s\n' "$expected" > "$sources/$marker"

ltc_sources="$(sed -n 's/^ *"\(libtomcrypt\/[A-Za-z0-9_/.-]*\.c\)",$/\1/p' \
    "$staging/sqlcipher-src-$version/src/libtomcrypt_sources.rs")"
if [[ -z "$ltc_sources" ]]; then
    echo "No LibTomCrypt sources listed in the SQLCipher crate" >&2
    exit 1
fi
{
    echo "set(BEAM_SDK_LIBTOMCRYPT_SOURCES"
    while IFS= read -r source; do
        if [[ ! -f "$sources/$source" ]]; then
            echo "Listed LibTomCrypt source is missing: $source" >&2
            exit 1
        fi
        echo "    $source"
    done <<< "$ltc_sources"
    echo ")"
} > "$sources/libtomcrypt_sources.cmake"

rm -rf "$dest"
mv "$sources" "$dest"
rm -rf "$staging"
trap - EXIT
cd "$dest" && pwd
