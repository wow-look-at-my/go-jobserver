#!/bin/sh
# Fetches the published js-snippets ES modules and their relative chunk imports from sites.pazer.build into an embeddable directory at build time.
set -eu

OUT="web/snippets"
BASE="https://sites.pazer.build/js-snippets/branch/library"
while [ "$#" -gt 0 ]; do
  case "$1" in
    -out) OUT="$2"; shift 2 ;;
    -base) BASE="${2%/}"; shift 2 ;;
    *) echo "fetch-snippets.sh: unknown arg: $1" >&2; exit 2 ;;
  esac
done

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

resolve_rel() {
  dir="$1"
  spec="$2"
  while :; do
    case "$spec" in
      ./*) spec="${spec#./}" ;;
      ../*)
        spec="${spec#../}"
        dir="$(dirname "$dir")"
        ;;
      *) break ;;
    esac
  done
  if [ "$dir" = "." ] || [ "$dir" = "/" ]; then
    printf '%s\n' "$spec"
  else
    printf '%s/%s\n' "$dir" "$spec"
  fi
}

fetch_mod() {
  rel="$1"
  dst="$TMP/$rel"
  [ -f "$dst" ] && return 0
  mkdir -p "$(dirname "$dst")"
  printf '// Code generated from %s; DO NOT EDIT.\n' "$BASE" > "$dst"
  curl -fsSL --retry 3 --retry-delay 1 "$BASE/$rel" >> "$dst"
  dir="$(dirname "$rel")"
  specs="$(grep -Eo "['\"]\.\.?/[^'\"[:space:]]+\.js['\"]" "$dst" 2>/dev/null | tr -d "\"'" | sort -u || true)"
  for spec in $specs; do
    target="$(resolve_rel "$dir" "$spec")"
    fetch_mod "$target"
  done
}

fetch_mod "ui/perf-graph.js"
fetch_mod "ui/dag-view.js"
fetch_mod "ui/fit-label.js"

rm -rf "$OUT"
mkdir -p "$OUT"
cp -R "$TMP"/. "$OUT"/
chmod -R a+rX "$OUT"
