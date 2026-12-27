#!/usr/bin/env bash
# Build the library and use it from C, C++, Python and C#, all on loopback.
# Run it at the root of the repository. C# is left out where there is no compiler for it.
set -euo pipefail

cargo build --locked --release -p velark-c --features kit
crate=$PWD/crates/velark-c
built=${CARGO_TARGET_DIR:-$PWD/target}/release
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
case $(uname -s) in
Darwin) library=libvelark_c.dylib ;;
Linux) library=libvelark_c.so ;;
*) library=velark_c.dll ;;
esac
cp "$built/$library" "$crate/include/velark_kit.h" "$work"
cd "$work"
export LD_LIBRARY_PATH=$work DYLD_LIBRARY_PATH=$work
strict=(-Wall -Wextra -Wpedantic -Werror "-I$crate/include")

echo "== C"
"${CC:-cc}" -std=c99 "${strict[@]}" "$crate/examples/echo.c" "$library" -o echo.exe
./echo.exe
"${CC:-cc}" -std=c99 "${strict[@]}" "$crate/examples/room.c" "$library" -o room.exe
./room.exe
"${CC:-cc}" -std=c99 "${strict[@]}" "$crate/examples/file.c" "$library" -o file.exe
./file.exe

echo "== C++"
cat > header.cpp <<'CPP'
#include "velark_kit.h"
static_assert(sizeof(void *) != 8 || sizeof(velark_event) == 72, "the layout that Rust has");
static_assert(sizeof(void *) != 8 || sizeof(velark_kit_event) == 136, "this one too");
int main() { return velark_abi() == VELARK_ABI ? 0 : 1; }
CPP
"${CXX:-c++}" -std=c++11 "${strict[@]}" header.cpp "$library" -o header.exe
./header.exe

echo "== Python"
python=$(command -v python3 || command -v python)
VELARK_LIBRARY=$work/$library PYTHONDONTWRITEBYTECODE=1 \
    "$python" -m unittest discover -s "$crate/python" -t "$crate/python"

echo "== C#"
framework=/c/Windows/Microsoft.NET/Framework64/v4.0.30319/csc.exe
if [ -x "$framework" ]; then
    cp "$crate"/csharp/*.cs .
    MSYS2_ARG_CONV_EXCL='*' "$framework" /nologo /warnaserror /platform:x64 /out:test.exe Velark.cs VelarkKit.cs Test.cs TestKit.cs
    ./test.exe velark_kit.h
elif command -v dotnet > /dev/null; then
    cp "$crate"/csharp/*.cs .
    version=$(dotnet --version | cut -d. -f1)
    cat > test.csproj <<XML
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net$version.0</TargetFramework>
    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
  </PropertyGroup>
</Project>
XML
    dotnet run --project test.csproj -- velark_kit.h
else
    echo "no compiler"
fi
