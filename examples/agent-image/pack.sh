#!/usr/bin/env bash
set -euo pipefail
if (( $# < 1 || $# > 2 )); then
  echo "Usage: $0 NEW_OUTPUT_DIRECTORY [FILES_JSON]" >&2
  exit 2
fi

here=$(cd "$(dirname "$0")" && pwd)
out=$1
skill=skills/hello-sample/SKILL.md
mkdir -- "$out"
stage=$(mktemp -d)
trap 'rm -r -- "$stage"' EXIT
install -m 0755 "$here/launch" "$stage/launch"
install -m 0644 "$here/agent.yaml" "$stage/agent.yaml"
mkdir -p "$stage/skills/hello-sample"
if (( $# == 2 )); then
  # Accept only this example's single file. Never use JSON keys as output paths.
  node - "$2" "$skill" > "$stage/$skill" <<'JS'
const { readFileSync } = require('node:fs');
const [input, key] = process.argv.slice(2);
const { files } = JSON.parse(readFileSync(input, 'utf8'));
if (Object.keys(files).length !== 1 || typeof files[key] !== 'string' || !files[key].trim())
  throw Error('Expected exactly ' + key);
process.stdout.write(files[key]);
JS
else
  cp "$here/apm/vendor/hello-sample/$skill" "$stage/$skill"
fi
chmod 0644 "$stage/$skill"
tar --format=ustar --mtime=@0 --owner=0 --group=0 --numeric-owner -C "$stage" \
  -cf - agent.yaml launch "$skill" | gzip -n > "$stage/harness.tar.gz"
install -m 0644 "$stage/harness.tar.gz" "$out/harness.tar.gz"
(cd "$out" && sha256sum harness.tar.gz)
