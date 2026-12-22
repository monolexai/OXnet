#!/bin/sh
set -eu
ox_jobs=${OXV1_BUILD_JOBS:-1}
case "$ox_jobs" in
    *[!0-9]*|0*) echo "OXV1_BUILD_JOBS must be a positive integer" >&2; exit 2 ;;
esac
ox_repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
if [ -e "$ox_repo/.git" ]; then
    if [ ! -e "$ox_repo/vendor/OSOX/.git" ]; then
        git -C "$ox_repo" submodule update --init vendor/OSOX
    fi
    ox_pin=$(git -C "$ox_repo" ls-tree HEAD vendor/OSOX | awk '{print $3}')
    ox_head=$(git -C "$ox_repo/vendor/OSOX" rev-parse HEAD)
    if [ -z "$ox_pin" ] || [ "$ox_pin" != "$ox_head" ]; then
        echo "vendor/OSOX stands at ${ox_head}; this tree pins ${ox_pin:-nothing}" >&2
        exit 2
    fi
    if [ -n "$(git -C "$ox_repo/vendor/OSOX" status --porcelain --untracked-files=normal)" ]; then
        echo "vendor/OSOX has local changes; the painter source must be exactly $ox_pin" >&2
        exit 2
    fi
fi
cargo build --manifest-path "$ox_repo/oxnet-runtime/Cargo.toml" --target-dir "$ox_repo/oxnet-runtime/target" --locked --release --bin oxnet-runtime -j "$ox_jobs"
cargo build --manifest-path "$ox_repo/vendor/OSOX/Cargo.toml" --target-dir "$ox_repo/vendor/OSOX/target" --locked --release -p ox-tui --bin ox -j "$ox_jobs"
cargo build --manifest-path "$ox_repo/client/Cargo.toml" --target-dir "$ox_repo/client/target" --locked --release -j "$ox_jobs"
mkdir -p "$ox_repo/.local/ox1/releases"
ox_bundle=$(mktemp -d "$ox_repo/.local/ox1/releases/build-XXXXXXXX")
install -m 755 "$ox_repo/oxnet-runtime/target/release/oxnet-runtime" "$ox_bundle/oxnet-runtime"
ln -s oxnet-runtime "$ox_bundle/oxv1-runtime"
install -m 755 "$ox_repo/vendor/OSOX/target/release/ox" "$ox_bundle/ox-tui"
install -m 755 "$ox_repo/client/target/release/oxv1-client" "$ox_bundle/oxv1-client"
if [ "$(uname -s)" = Darwin ]; then
    codesign --force --sign - "$ox_bundle/oxnet-runtime"
    codesign --force --sign - "$ox_bundle/ox-tui"
    codesign --force --sign - "$ox_bundle/oxv1-client"
    if [ "${OPENCLIS_VERIFY:-0}" = "1" ]; then
        codesign --verify --strict "$ox_bundle/oxnet-runtime"
        codesign --verify --strict "$ox_bundle/ox-tui"
        codesign --verify --strict "$ox_bundle/oxv1-client"
    fi
fi
ox_current="$ox_repo/.local/ox1/current"
if [ -e "$ox_current" ] && [ ! -L "$ox_current" ]; then
    echo "Refusing to replace non-symlink $ox_current" >&2
    exit 2
fi
ln -sfn "$ox_bundle" "$ox_current"
echo "OX1_BUNDLE=$ox_bundle"
shasum -a 256 "$ox_bundle/oxv1-runtime" "$ox_bundle/ox-tui" "$ox_bundle/oxv1-client"
