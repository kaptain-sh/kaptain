#!/usr/bin/env bash
# Regenerates the logo and banner in docs/brand from the sources in this directory.
#
#   ./hack/brand/build.sh
#
# Requires node and npm, python3, ffmpeg, and the DejaVu Sans font.
#
# - logo.mjs draws the logo into docs/brand/logo.
# - banner.py draws the banner frames as SVG, with the logo in the title.
# - render.mjs renders the SVGs at 1800 px wide, twice the README display width.
# - ffmpeg overlays the title and writes a 25 fps GIF with one shared palette.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="$HERE/../../docs/brand"
WIDTH=1800

cd "$HERE"
[[ -d node_modules ]] || npm ci --silent --no-audit --no-fund
node logo.mjs

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
python3 banner.py "$TMP"
node render.mjs "$TMP" "$WIDTH"
ffmpeg -loglevel error -y -framerate 25 -i "$TMP/frames/%04d.png" -i "$TMP/title.png" \
  -filter_complex "[0][1]overlay=format=gbrp,split[a][b];[a]palettegen=max_colors=256:stats_mode=full[p];[b][p]paletteuse=dither=none:diff_mode=rectangle" \
  "$OUT/banner/kaptain-banner.gif"
