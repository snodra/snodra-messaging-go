#!/bin/sh
# Writes a version into every file of this repository that carries it. Run from the repository root:
#
#   scripts/bump-version.sh 0.2.0
#
# - version.go: the Version constant (the client version the library announces to the hub).
# - <module>/go.mod (observability, kafka, sql, mongo, rabbitmq): requirement on the root module becomes vX.Y.Z,
#   the version tagged with it. A consumer resolves each module through that line, so it must name a release.
# - go.work: the workspace replaces that same version with the root at HEAD, so development and CI
#   build the modules against the code next to them, never against a download.
# - README.md and <module>/README.md: every `go get` line asks for @vX.Y.Z, so the install commands a
#   reader copies are the release's (readme_test.go checks them against Version). Each README must
#   have at least one such line, and no `go get` line may lack its @v version.
#
# <module>/go.sum is not written here: the release job lets `go mod tidy` record the root
# module's hashes once the tag exists (see the version job in .github/workflows/ci.yml).
#
# Fails, changing nothing, when a file no longer has the line it expects, so a moved version is
# caught by the tests (scripts/bump-version.test.sh) and not by a release: every file is prepared
# before any is written.
set -eu

module=github.com/snodra/snodra-messaging-go

version=${1:-}
grep -Eqx '(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)' <<EOF || { echo "usage: $0 X.Y.Z" >&2; exit 2; }
$version
EOF

modules="observability kafka sql mongo rabbitmq"
files="version.go go.work"
readmes="README.md"
for m in $modules; do
  files="$files $m/go.mod"
  readmes="$readmes $m/README.md"
done

# A failure leaves the files already prepared as .tmp: they go too, so a failed run writes nothing.
cleanup() {
  for f in $files $readmes; do rm -f "$f.tmp"; done
}
trap cleanup EXIT

# rewrite FILE AWK-PROGRAM: FILE.tmp carries the program's changes; the program sets done=1 when it
# replaced the version. The prepared files are written together at the end.
prepared=""
rewrite() {
  if ! awk -v v="$version" -v module="$module" "$2"' END { exit !done }' "$1" >"$1.tmp"; then
    echo "bump-version: no version to replace in $1" >&2
    exit 1
  fi
  prepared="$prepared $1"
}

rewrite version.go '
  /^const Version = "/ { $0 = "const Version = \"" v "\""; done = 1 }
  { print }'

# The requirement on exactly this module path, in a require block or on a require line.
for m in $modules; do
  rewrite "$m/go.mod" '
    /^\)/ { block = 0 }
    (block && $1 == module) || ($1 == "require" && $2 == module) {
      sub(/ v[^ ]+/, " v" v)
      done = 1
    }
    /^require \($/ { block = 1 }
    { print }'
done

rewrite go.work '
  $1 == "replace" && $2 == module && $4 == "=>" { $3 = "v" v; done = 1 }
  { print }'

# Every `go get` line of a README asks for the release: its @v<version> becomes @vX.Y.Z. A README
# without such a line, or a line that asks for no version (@latest, none), fails the bump.
for readme in $readmes; do
  # shellcheck disable=SC2016 # the quotes are awk's, not the shell's
  rewrite "$readme" '
    /^[[:space:]]*go get / {
      if (gsub(/@v[0-9][0-9.]*/, "@v" v) == 0) { bad = 1 }
      lines = lines + 1
    }
    { print }
    END { done = (lines > 0 && !bad) }'
done

for f in $prepared; do mv "$f.tmp" "$f"; done
