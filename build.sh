#!/bin/sh
# Build release assets for Linux-based Stations. Desktop installers build natively.
set -eu
cd "$(dirname "$0")"
: "${VERSION:=dev}" "${REPO:=newfpv/YaJarvis}" "${ZIG:=zig}"
# Optional persistent dependency cache for isolated Lite 2 build directories.
if [ "${STATION_CORE_ONLY:-0}" = 1 ] && [ -n "${YAJARVIS_CORE_TARGET_DIR:-}" ] && [ -z "${CARGO_TARGET_DIR:-}" ]; then
    case "$YAJARVIS_CORE_TARGET_DIR" in
        /*) export CARGO_TARGET_DIR="$YAJARVIS_CORE_TARGET_DIR" ;;
        *) echo "YAJARVIS_CORE_TARGET_DIR must be absolute" >&2; exit 1 ;;
    esac
fi
VERSION=${VERSION#v}
export JARVIS_VERSION="$VERSION" JARVIS_REPO="$REPO"
if [ -z "${STATION_PLUGIN_IDS:-}" ] && [ -z "${JARVIS_UI:-}" ]; then
    npm run build:panel
fi
out="$PWD/build/release"
tools="$PWD/build/station-build"
mkdir -p "$out" "$tools"
ZIG=$(command -v "$ZIG")
export ZIG
cat > "$tools/cc" <<'EOF'
#!/bin/sh
original=$#
while [ "$original" -gt 0 ]; do
    case "$1" in --target=*) ;; *) set -- "$@" "$1" ;; esac
    shift
    original=$((original - 1))
done
exec "$ZIG" cc -target "$JARVIS_ZIG_TARGET" ${JARVIS_ZIG_CPU:+-mcpu="$JARVIS_ZIG_CPU"} "$@"
EOF
cat > "$tools/ar" <<'EOF'
#!/bin/sh
exec "$ZIG" ar "$@"
EOF
chmod +x "$tools/cc" "$tools/ar"
# Opus caches absolute compiler and toolchain paths across temporary checkouts.
compiler_dir=$tools
toolchain="$PWD/scripts/aarch64-musl.cmake"
if [ -n "${YAJARVIS_CORE_TARGET_DIR:-}" ] && [ "${CARGO_TARGET_DIR:-}" = "$YAJARVIS_CORE_TARGET_DIR" ]; then
    compiler_id=$(cat "$tools/cc" "$tools/ar" "$toolchain" | sha256sum | cut -d' ' -f1)
    compiler_dir="$CARGO_TARGET_DIR/yj-tools/$compiler_id"
    mkdir -p "$compiler_dir"
    for src in "$tools/cc" "$tools/ar" "$toolchain"; do
        dest="$compiler_dir/${src##*/}"
        if [ ! -f "$dest" ]; then
            cp -p "$src" "$dest.$$"
            mv "$dest.$$" "$dest"
        fi
    done
    toolchain="$compiler_dir/aarch64-musl.cmake"
fi

"$ZIG" cc -target arm-linux-gnueabihf.2.30 -mcpu=cortex_a7 -shared -fPIC -O2 -s -Wl,--version-script=station/vqe_tap.map -o "$tools/vqe_tap-armhf.so" station/vqe_tap.c -ldl
"$ZIG" cc -target aarch64-linux-gnu.2.30 -shared -fPIC -O2 -s -Wl,--version-script=station/vqe_tap.map -o "$tools/vqe_tap-arm64.so" station/vqe_tap.c -ldl
"$ZIG" cc -target arm-linux-gnueabihf.2.30 -mcpu=cortex_a7 -O2 -s -o "$tools/spotcmd" station/spotcmd.c -ldl
"$ZIG" cc -target aarch64-linux-gnu.2.30 -O2 -s -o "$tools/spotcmd-arm64" station/spotcmd.c -ldl
export JARVIS_SPOTCMD_ARM64_PATH="$tools/spotcmd-arm64"
"$ZIG" cc -target arm-linux-gnueabihf.2.17 -Os -s -o "$tools/mini1-pcm" station/mini1-pcm.c -ldl
"$ZIG" cc -target arm-linux-gnueabihf.2.30 -mcpu=cortex_a7 -O2 -s -Wl,--disable-new-dtags,-rpath,/system/vendor/quasar/libs -o "$tools/jarvis-vqe-armhf" station/jarvis_vqe.c -ldl -lm
"$ZIG" cc -target aarch64-linux-gnu.2.30 -O2 -s -Wl,--disable-new-dtags,-rpath,/system/vendor/quasar/libs -o "$tools/jarvis-vqe-arm64" station/jarvis_vqe.c -ldl -lm
"$ZIG" cc -target arm-linux-gnueabihf.2.30 -mcpu=cortex_a7 -O2 -s -Wl,--disable-new-dtags,-rpath,/system/vendor/quasar/libs -o "$tools/jarvis-bio-armhf" station/jarvis_bio.c -ldl -lm
"$ZIG" cc -target aarch64-linux-gnu.2.30 -O2 -s -Wl,--disable-new-dtags,-rpath,/system/vendor/quasar/libs -o "$tools/jarvis-bio-arm64" station/jarvis_bio.c -ldl -lm
export JARVIS_VQE_ARMHF_PATH="$tools/jarvis-vqe-armhf"
export JARVIS_VQE_ARM64_PATH="$tools/jarvis-vqe-arm64"
export JARVIS_BIO_ARMHF_PATH="$tools/jarvis-bio-armhf"
export JARVIS_BIO_ARM64_PATH="$tools/jarvis-bio-arm64"

manifest="$out/rust-builds.json"
printf '{"version":"%s","builds":[' "$VERSION" > "$manifest"
comma=
core_assets=
for arch in ${STATION_ARCHES:-arm64 armv7}; do
    case "$arch" in
        arm64)
            target=aarch64-unknown-linux-musl
            export JARVIS_ZIG_TARGET=aarch64-linux-musl JARVIS_ZIG_CPU= JARVIS_CMAKE_CPU=aarch64
            ;;
        armv7)
            target=armv7-unknown-linux-musleabihf
            export JARVIS_ZIG_TARGET=arm-linux-musleabihf JARVIS_ZIG_CPU=cortex_a7 JARVIS_CMAKE_CPU=armv7
            includes=$("$tools/cc" -E -v -x c /dev/null 2>&1 | sed -n '/^#include <\.\.\.>/,/^End of search list\./s/^ \(.*\)$/-isystem "\1"/p' | tr '\n' ' ')
            test -n "$includes"
            export BINDGEN_EXTRA_CLANG_ARGS_armv7_unknown_linux_musleabihf="-nostdinc $includes"
            ;;
        *) echo "Unknown Station architecture: $arch" >&2; exit 1 ;;
    esac
    env_target=$(printf '%s' "$target" | tr - _)
    export "CC_$env_target=$compiler_dir/cc" "AR_$env_target=$compiler_dir/ar"
    export "CMAKE_TOOLCHAIN_FILE_$env_target=$toolchain" "CMAKE_GENERATOR_$env_target=Ninja"
    export JARVIS_CMAKE_CC="$compiler_dir/cc" JARVIS_CMAKE_AR="$compiler_dir/ar"
    release="${CARGO_TARGET_DIR:-$PWD/jarvis/target}/$target/release"
    if [ -n "${STATION_PLUGIN_IDS:-}" ]; then
        sh scripts/pack-official.sh "$out" "$arch" "$target" "$release" $STATION_PLUGIN_IDS
        continue
    fi
    (cd jarvis && cargo build --locked --release --target "$target" -p jarvis &&
        cargo build --locked --release --target "$target" -p jarvis-station)
    stage="$tools/$arch"
    mkdir -p "$stage"
    cp "$release/jarvis" "$stage/jarvisd"
    cp "$release/jarvis-supervisor" "$stage/"
    cp "$tools"/vqe_tap-*.so "$tools"/jarvis-vqe-* "$tools"/jarvis-bio-* "$tools/spotcmd" "$tools/mini1-pcm" models/wake.bin models/oww.bin models/wake_oww.bin "$stage/"
    for file in jarvisd.sh S98jarvisd; do tr -d '\r' < "station/$file" > "$stage/$file"; done
    rm -f "$out/station-$arch.zip"
    (cd "$stage" && zip -q "$out/station-$arch.zip" jarvisd jarvis-supervisor vqe_tap-*.so jarvis-vqe-* jarvis-bio-* spotcmd mini1-pcm wake.bin oww.bin wake_oww.bin jarvisd.sh S98jarvisd)
    cp "$stage/jarvisd" "$out/jarvisd-$arch"
    core_assets="$core_assets jarvisd-$arch"
    bytes=$(wc -c < "$stage/jarvisd" | tr -d '[:space:]')
    printf '%s{"arch":"%s","asset":"jarvisd-%s","modules":[],"bytes":%s}' "$comma" "$arch" "$arch" "$bytes" >> "$manifest"
    if [ "${STATION_CORE_ONLY:-0}" != 1 ]; then
        sh scripts/pack-official.sh "$out" "$arch" "$target" "$release"
    fi
    comma=,
done
printf ']}\n' >> "$manifest"
if [ -n "${STATION_PLUGIN_IDS:-}" ]; then
    (cd "$out" && sha256sum plugin-*.zip > SHA256SUMS)
    exit
fi
cp "$tools/vqe_tap-arm64.so" "$tools/vqe_tap-armhf.so" "$tools/jarvis-vqe-arm64" "$tools/jarvis-vqe-armhf" "$tools/jarvis-bio-arm64" "$tools/jarvis-bio-armhf" "$out/"
tr -d '\r' < station/jarvisd.sh > "$out/jarvisd.sh"
for file in install.sh install.ps1; do
    sed "s#__REPO__#$REPO#g" "installer/$file" | tr -d '\r' > "$out/$file"
done
tar -czf "$out/THIRD_PARTY_NOTICES.tar.gz" LICENSE LICENSES THIRD_PARTY.md CREDITS.md
sh scripts/pack-plugins.sh "$out"
# core_assets contains only names formed from the two known architectures.
(cd "$out" && sha256sum station-*.zip $core_assets vqe_tap-*.so jarvis-vqe-* jarvis-bio-* jarvisd.sh install.* plugin-*.zip rust-builds.json THIRD_PARTY_NOTICES.tar.gz > SHA256SUMS)
