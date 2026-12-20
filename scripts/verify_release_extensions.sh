#!/bin/sh
set -eu

if [ "$#" -lt 2 ]; then
    printf '%s\n' \
        'usage: scripts/verify_release_extensions.sh <extracted-root> <extension>...' >&2
    exit 64
fi

root=$1
shift

for extension do
    package="$root/extensions/$extension"
    manifest="$package/extension.toml"
    executable="$package/${extension}_extension"

    if [ ! -d "$package" ]; then
        printf 'release extension %s: package directory is missing\n' "$extension" >&2
        exit 1
    fi
    if [ ! -f "$manifest" ]; then
        printf 'release extension %s: extension.toml is missing\n' "$extension" >&2
        exit 1
    fi
    if [ ! -f "$executable" ] || [ ! -x "$executable" ]; then
        printf 'release extension %s: declared executable is missing\n' "$extension" >&2
        exit 1
    fi
    if ! "$root/tower" extension check "$package" >/dev/null 2>&1; then
        printf 'release extension %s: static validation failed\n' "$extension" >&2
        exit 1
    fi
done
