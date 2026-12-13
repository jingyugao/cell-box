# A standalone Cellbox Agent Image

This example packages a single local Skill for Codex and Claude Code. The
application layer contains a v1alpha2 `agent.yaml`, an executable
`launch`, and `skills/hello-sample/SKILL.md`. The base image supplies
`/usr/bin/node` (18 or newer) and any agent binaries you intend to run.
The sample keeps the workload alive without starting a model or listening
on a port.

## Build offline

From this directory, use Bash, GNU tar, coreutils and gzip on Linux.
Choose a new output directory for each build.

```sh
work=$(mktemp -d)
./pack.sh "$work/A"
tar -tzf "$work/A/harness.tar.gz"
```

The printed SHA-256 of `harness.tar.gz` is the Harness revision. The build
above takes the checked-in Skill directly and skips APM verification.

## Optional frozen APM input

This path requires Node.js 18+ on the build host for JSON input,
`/usr/bin/bwrap` and permission to create user and network namespaces.
From the source repository root, build the importer with Go 1.26.

```sh
go build -o "$work/cellbox-apm-skills" ./cmd/cellbox-apm-skills
```

Back in this directory, point
`APM_DIR` at the unpacked APM 0.40.1 Linux distribution. Use the reviewed
lock digest below. Keep this pin separate from any untrusted input.

```sh
pin=6b3d71c051f141b7634e0bb7aa8b023b6266a83c3ed5f8cef2a81dca7839cf12
"$work/cellbox-apm-skills" "$APM_DIR" "$PWD/apm" "$pin" > "$work/files.json"
./pack.sh "$work/frozen" "$work/files.json"
cmp "$work/A/harness.tar.gz" "$work/frozen/harness.tar.gz"
```

The importer runs `apm install --frozen` offline with an empty HOME. It
accepts 1–64 local, single-file packages for both clients, one per
`vendor/<name>/skills/<name>/SKILL.md`. Use only `name` and `description`
in the front matter. The command checks both installed copies against
the reviewed lock and source, then emits `{"files":{...}}` on stdout and
the lock digest on stderr. Check its exit status before using the output.
Review the Skill instructions separately.

The packer accepts exactly one Skill file from the tool. Neither the APM
runtime nor the project lockfile goes into the archive.

## Switch and roll back

Create a second version with a different greeting using local input.

```sh
node - > "$work/B.json" <<'JS'
const key = 'skills/hello-sample/SKILL.md';
const a = require('node:fs').readFileSync('apm/vendor/hello-sample/' + key, 'utf8');
const b = a.replace('Hello Cellbox A', 'Hello Cellbox B').replace('CELLBOX_HELLO_A', 'CELLBOX_HELLO_B');
console.log(JSON.stringify({ files: { [key]: b } }));
JS
./pack.sh "$work/B" "$work/B.json"
```

This edit demonstrates the packaging step only. For a verified update,
change the local dependency, rebuild and review the lockfile, and rerun
the frozen import with the new pin.

On a profile with mounted releases and `workloadHotSwitch`, extract
each archive under `$CELLBOX_WORKLOAD_RELEASES/versions/<revision>/`
through the operator's trusted read-only mount. Preserve executable
permissions. Pin A with `harnessRevision` on the initial template revision.
To switch, send `PUT /v1/boxes/{id}/workload` with `revision` B,
`expectedRevision` A and a fresh `requestId`. Verify `state=ready` and
`activeRevision=B` using GET. Swap the digests and use a new request ID
to roll back. Use full archive hashes in place of A and B.

The entrypoint creates links under `~/.agents/skills` and
`~/.claude/skills` only when the name is free. It updates its private
`~/.cellbox-hello-sample/current` symlink atomically, verifies the Skill
and writes the Guest readiness file when requested. Existing user Skills
and dangling links take precedence. Keep the state directory private to the
workload user. The launcher rejects unknown private pointers before
creating client links. It can switch away from an unmounted revision.
Mount the target version before switching or rolling back. Check the
description in a fresh agent session after each switch.
