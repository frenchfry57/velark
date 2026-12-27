#!/usr/bin/env bash
# Build velark-c for one target and pack it for people who do not have Rust.
# Run it at the root of the repository:
#   crates/velark-c/package.sh x86_64-unknown-linux-gnu dist
# It wants the target installed. For Android, ANDROID_NDK_LATEST_HOME says where the NDK is.
set -euo pipefail

target=$1
mkdir -p "$2"
out=$(cd "$2" && pwd)
crate=crates/velark-c
version=$(cargo pkgid --locked -p velark-c | sed 's/.*[#@]//')
# What Cargo says is read below, and colors would get into it.
export CARGO_TERM_COLOR=never
# The oldest systems that the library is linked for.
android=21
export MACOSX_DEPLOYMENT_TARGET=11.0 IPHONEOS_DEPLOYMENT_TARGET=13.0

files=(libvelark_c.so libvelark_c.a)
symbols=(nm -D --defined-only)
archive_symbols=(nm -g --defined-only)
strip=(strip --strip-debug)
case $target in
x86_64-unknown-linux-gnu | aarch64-unknown-linux-gnu)
    platform=linux-${target%%-*}
    ;;
aarch64-linux-android | x86_64-linux-android)
    platform=android-${target%%-*}
    needs="Android 5.0 (API level $android) or later, also with memory pages of 16 KiB."
    tools=$ANDROID_NDK_LATEST_HOME/toolchains/llvm/prebuilt/linux-x86_64/bin
    upper=$(echo "$target" | tr 'a-z-' 'A-Z_')
    # Linked against the oldest system, where a function that it lacks is an error and
    # not a surprise on the phone.
    export "CARGO_TARGET_${upper}_LINKER=$tools/${target}$android-clang"
    export "CARGO_TARGET_${upper}_RUSTFLAGS=-Clink-arg=-Wl,--no-undefined"
    symbols=("$tools/llvm-nm" -D --defined-only)
    archive_symbols=("$tools/llvm-nm" -g --defined-only)
    strip=("$tools/llvm-strip" --strip-debug)
    ;;
aarch64-apple-darwin | x86_64-apple-darwin | aarch64-apple-ios)
    platform=macos-${target%%-*}
    needs="macOS $MACOSX_DEPLOYMENT_TARGET or later."
    if [ "$target" = aarch64-apple-ios ]; then
        platform=ios-aarch64
        needs="iOS $IPHONEOS_DEPLOYMENT_TARGET or later, on devices and not in the simulator. Use the static library: the App Store takes no loose shared ones."
    fi
    files=(libvelark_c.dylib libvelark_c.a)
    symbols=(nm -gU)
    archive_symbols=(nm -gU)
    strip=(strip -S)
    ;;
x86_64-pc-windows-msvc)
    platform=windows-x86_64
    needs="Windows 10 or later, with the Visual C++ runtime (vcruntime140.dll)."
    files=(velark_c.dll velark_c.dll.lib velark_c.lib)
    ;;
*)
    echo "no package for $target" >&2
    exit 2
    ;;
esac

name=velark-c-$version-$platform
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
root=$work/$name
mkdir -p "$root"/{include,examples,csharp,python}

# What a C compiler finds in the header, and what the library has to export.
functions() {
    sed -nE 's/^[a-z][a-z0-9_ ]*[ *](velark_[a-z0-9_]+)\(.*/\1/p' "$@" | sort
}
# What the library exports.
exported() {
    if [ "$target" = x86_64-pc-windows-msvc ]; then
        MSYS2_ARG_CONV_EXCL='*' dumpbin /nologo /exports "$(cygpath -w "$1")" |
            tr -d '\r' | awk '$1 ~ /^[0-9]+$/ && $3 ~ /^[0-9A-F]+$/ && NF >= 4 {print $4}' | sort
    else
        "${symbols[@]}" "$1" | awk '{print $NF}' | sed 's/^_velark/velark/' | sort
    fi
}

for kit in "" kit; do
    folder=$root/lib${kit:+-kit}
    mkdir "$folder"
    # The compiler says which system libraries a program with the static one needs.
    cargo rustc --locked --release -p velark-c --lib --target "$target" ${kit:+--features kit} \
        -- --print native-static-libs 2>&1 | tee "$work/build.log"
    links=$(sed -n 's/.*native-static-libs: *//p' "$work/build.log" | tail -1 | tr -d '\r')
    for file in "${files[@]}"; do
        cp "${CARGO_TARGET_DIR:-target}/$target/release/$file" "$folder"
        case $file in
        *.a) "${strip[@]}" "$folder/$file" ;;
        esac
    done
    echo "$links" > "$folder/static-needs.txt"

    headers=("$crate/include/velark.h")
    [ -z "$kit" ] || headers+=("$crate/include/velark_kit.h")
    functions "${headers[@]}" > "$work/header"
    exported "$folder/${files[0]}" > "$work/library"
    # Neither a function that is missing nor one that nobody has described.
    diff "$work/header" "$work/library"
    [ -s "$work/header" ]
    if [ "$target" != x86_64-pc-windows-msvc ]; then
        # Some tools complain about members that they cannot read, and list the others.
        { "${archive_symbols[@]}" "$folder/libvelark_c.a" 2> /dev/null || true; } |
            awk '{print $NF}' | sed 's/^_velark/velark/' | sort -u > "$work/archive"
        missing=$(comm -23 "$work/header" "$work/archive")
        [ -z "$missing" ] || { echo "not in the static library: $missing" >&2; exit 1; }
    fi
    echo "$(wc -l < "$work/header" | tr -d " ") functions in ${folder##*/}, as in the headers"
    ls -l "$folder"
done

if [ "${platform%%-*}" = linux ]; then
    glibc=$(cat "$root"/lib*/*.so | tr -c '[:alnum:]_.' '\n' | sed -n 's/^GLIBC_\([0-9.]*\)$/\1/p' | sort -Vu | tail -1)
    needs="Linux with glibc $glibc or later. Not for musl, such as in Alpine."
fi

cp "$crate"/include/*.h "$root/include"
cp "$crate"/examples/*.c "$root/examples"
cp LICENSE "$root"
for from in "$crate"/csharp/*.cs "$crate"/python/*.py; do
    case ${from##*/} in
    Test* | test_*) ;;
    *.cs) cp "$from" "$root/csharp" ;;
    *) cp "$from" "$root/python" ;;
    esac
done

# The licenses of what the library with the kit contains beside Velark.
{
    echo "The library in lib-kit contains these packages. Both libraries contain parts of the"
    echo "standard library of Rust, which is under the MIT license or Apache-2.0, see"
    echo "https://github.com/rust-lang/rust/blob/master/COPYRIGHT."
    cargo tree --locked -p velark-c --features kit --target "$target" -e normal,no-proc-macro \
        --prefix none -f '{p} {l}' | sed 's/ (\*)$//' | sort -u |
        while read -r package number license; do
            case $license in *velark*) continue ;; esac
            printf '\n==== %s %s: %s\n\n' "$package" "${number#v}" "$license"
            folder=$(ls -d "${CARGO_HOME:-$HOME/.cargo}"/registry/src/*/"$package-${number#v}" | head -1)
            text=$(find "$folder" -maxdepth 1 -iname "license*" | sort | awk '/[Mm][Ii][Tt]/ {mit = $0} {any = $0} END {print mit ? mit : any}')
            cat "$text"
        done
} > "$root/THIRD-PARTY.txt"

cat > "$root/README.md" <<README
# velark-c $version for $platform

An encrypted real-time transport over UDP, and rooms, shared state, calls and streams on top of
it, for C, C++, C#, Python and whatever else can call a C library.

**Experimental.** Nobody independent has audited it, and it has not been tested on a real network.

Runs on: $needs

| | |
| --- | --- |
| \`include\` | The headers for C and C++, which explain every function |
| \`lib\` | The transport alone: \`velark.h\` |
| \`lib-kit\` | The transport and the kit: \`velark.h\` and \`velark_kit.h\` |
| \`csharp\`, \`python\` | Files to put into your program: one for \`lib\`, and a second one for the kit |
| \`examples\` | \`echo.c\` for either library, \`room.c\` and \`file.c\` for the one with the kit |

Take one of the two libraries, not both. Both have a shared and a static library.
A program with the static one also needs what \`static-needs.txt\` beside it lists.

How to use it: https://github.com/YVL113/velark/tree/v$version/crates/velark-c
README

cd "$work"
rm -f "$out/$name".*
case $platform in
# The tar of Windows writes zip files. The one that comes with Git does not.
windows-*) "$(cygpath "$SYSTEMROOT")/System32/tar.exe" -a -cf "$(cygpath -w "$out/$name.zip")" "$name" ;;
*) tar -czf "$out/$name.tar.gz" "$name" ;;
esac
ls -l "$out/$name".*
