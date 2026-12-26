#!/bin/sh
# Builds a shared library with the C ABI of ADBC, for driver managers of any language.
#
#   scripts/build_driver.sh OUTPUT [SOURCE] [CRYSTAL_OPTION...]
#
# SOURCE defaults to this shard, i.e. the Flight SQL driver. Another program can require
# "arrow-adbc" and register its own driver with AdbcDriverBridge.
set -eu
output=${1:?usage: $0 OUTPUT [SOURCE] [CRYSTAL_OPTION...]}
shift
root=$(cd "$(dirname "$0")/.." && pwd)
source=${1:-"$root/src/arrow-adbc.cr"}
[ $# -eq 0 ] || shift

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT INT TERM

# The library must not share the garbage collector of an application that has one, such as another
# Crystal program: link it statically and export nothing but the entry points.
if [ -z "${GC_ARCHIVE:-}" ]; then
  for directory in $(pkg-config --variable=libdir bdw-gc 2>/dev/null || true) /opt/homebrew/lib /usr/local/lib /usr/lib /usr/lib/*-linux-gnu; do
    if [ -f "$directory/libgc.a" ]; then
      GC_ARCHIVE=$directory/libgc.a
      break
    fi
  done
fi
if [ -z "${GC_ARCHIVE:-}" ]; then
  echo "libgc.a not found; set GC_ARCHIVE to its path" >&2
  exit 1
fi
# With pkg-config, Crystal links what it says; otherwise it searches CRYSTAL_LIBRARY_PATH
ln -s "$GC_ARCHIVE" "$work/libgc.a"
printf 'Name: bdw-gc\nDescription: static\nVersion: %s\nLibs: %s\n' \
  "$(pkg-config --modversion bdw-gc 2>/dev/null || echo 8.2.0)" "$GC_ARCHIVE" > "$work/bdw-gc.pc"

CRYSTAL_LIBRARY_PATH="$work:$(crystal env CRYSTAL_LIBRARY_PATH)"
PKG_CONFIG_PATH="$work${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
export CRYSTAL_LIBRARY_PATH PKG_CONFIG_PATH

if [ "$(uname)" = Darwin ]; then
  printf '_AdbcDriverInit\n_arrow_adbc_driver_init\n' > "$work/exports"
  crystal build "$source" --release -o "$output" -Darrow_adbc_export -Dwithout_main --link-flags \
    "-dynamiclib -Wl,-exported_symbols_list,$work/exports -install_name @rpath/$(basename "$output") ${LINK_FLAGS:-}" "$@"
else
  # ELF linkers take what follows an @ in a symbol for a version, and names of Crystal methods can
  # contain one. So everything but the entry points is made local before linking.
  crystal build "$source" --release -o "$work/driver" -Darrow_adbc_export -Dwithout_main --cross-compile \
    --target "$(crystal --version | sed -n 's/^Default target: //p')" "$@" > "$work/link"
  objcopy --keep-global-symbol=AdbcDriverInit --keep-global-symbol=arrow_adbc_driver_init "$work/driver.o"
  # What Crystal prints is `cc DRIVER.o -o DRIVER FLAGS LIBRARIES`
  libraries=$(sed -n "s|^cc .*-o [^ ]*/driver'* ||p" "$work/link")
  eval "cc '$work/driver.o' -o '$output' -shared -Wl,-Bsymbolic -Wl,--exclude-libs,ALL -Wl,-soname,$(basename "$output") ${LINK_FLAGS:-} $libraries"
fi
