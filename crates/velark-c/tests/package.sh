#!/usr/bin/env bash
# Unpack what package.sh made and use it like somebody who only has that file: C and C++ with the
# shared and the static library, Python and C#. All on loopback.
# Run it at the root of the repository, on Windows in a shell that has the Visual C++ compiler:
#   crates/velark-c/tests/package.sh dist/velark-c-0.1.0-linux-x86_64.tar.gz
set -euo pipefail

tests=$PWD/crates/velark-c
archive=$(cd "$(dirname "$1")" && pwd)/${1##*/}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
case $archive in
*.zip) "$(cygpath "$SYSTEMROOT")/System32/tar.exe" -xf "$(cygpath -w "$archive")" ;;
*) tar -xzf "$archive" ;;
esac
package=$(echo "$work"/velark-c-*)
for file in README.md LICENSE THIRD-PARTY.txt include/velark.h include/velark_kit.h \
    csharp/Velark.cs python/velark.py; do
    test -s "$package/$file"
done
cat "$package/README.md"
# Where a program looks for libraries: in its own folder.
case $(uname -s) in
Darwin) beside=@executable_path ;;
*) beside='$ORIGIN' ;;
esac
cat > header.cpp <<'CPP'
#include "velark_kit.h"
int main() { return velark_abi() == VELARK_ABI ? 0 : 1; }
CPP

for folder in lib lib-kit; do
    from=$package/$folder
    needs=$(cat "$from/static-needs.txt")
    programs=("$package/examples/echo.c" header.cpp)
    [ $folder = lib ] || programs+=("$package"/examples/{room,file}.c)
    for program in "${programs[@]}"; do
        rm -rf run && mkdir run
        echo "== ${program##*/} with $folder"
        case $(uname -s) in
        MINGW* | MSYS*)
            # The paths are in the form that cl.exe wants, so the shell has to leave them alone.
            export MSYS2_ARG_CONV_EXCL="*"
            built=(cl -nologo -W4 -WX "-I$(cygpath -w "$package/include")" "$(cygpath -w "$program")")
            # shellcheck disable=SC2086 # Several libraries.
            "${built[@]}" -MD -Ferun/static.exe -link "$(cygpath -w "$from/velark_c.lib")" $needs
            "${built[@]}" -MD -Ferun/shared.exe -link "$(cygpath -w "$from/velark_c.dll.lib")"
            unset MSYS2_ARG_CONV_EXCL
            cp "$from/velark_c.dll" run
            ;;
        *)
            case $program in
            *.cpp) compile=("${CXX:-c++}" -std=c++11) ;;
            *) compile=("${CC:-cc}" -std=c99) ;;
            esac
            compile+=(-Wall -Wextra -Wpedantic -Werror "-I$package/include" "$program")
            # shellcheck disable=SC2086
            "${compile[@]}" "$from/libvelark_c.a" $needs -o run/static.exe
            # It has to be found beside the program, wherever that is.
            "${compile[@]}" "-L$from" -lvelark_c "-Wl,-rpath,$beside" -o run/shared.exe
            cp "$from"/libvelark_c.{so,dylib} run 2> /dev/null || true
            ;;
        esac
        ./run/static.exe
        ./run/shared.exe
    done
done

library=$(ls "$package"/lib-kit/*.dll "$package"/lib-kit/*.so "$package"/lib-kit/*.dylib 2> /dev/null || true)
echo "== Python"
cp "$tests"/python/test_*.py "$package/python"
VELARK_LIBRARY=$library PYTHONDONTWRITEBYTECODE=1 "$(command -v python3 || command -v python)" \
    -m unittest discover -s "$package/python" -t "$package/python"

echo "== C#"
mkdir csharp && cd csharp
cp "$package"/csharp/*.cs "$tests"/csharp/Test*.cs "$package/include/velark_kit.h" "$library" .
if ! command -v dotnet > /dev/null; then
    echo "no compiler"
    exit
fi
cat > test.csproj <<XML
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net$(dotnet --version | cut -d. -f1).0</TargetFramework>
    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
  </PropertyGroup>
</Project>
XML
LD_LIBRARY_PATH=$PWD DYLD_LIBRARY_PATH=$PWD PATH=$PWD:$PATH dotnet run --project test.csproj -- velark_kit.h
