#!/usr/bin/env bash
# scripts/vendor-basyx.sh — embed BaSyx Go's read path as a Go module.
#
# Usage:
#   scripts/vendor-basyx.sh <tag>          # e.g. v1.1.6
#
# The adapter reads PostgreSQL event content through BaSyx Go's own read
# functions. They live in BaSyx Go's internal/ packages, which only
# code inside that module may import, so the needed packages are copied —
# BaSyx Go is MIT-licensed — into third_party/basyx-go-components/ under
# their original module path, and a shim package pkg/readapi inside that
# module re-exports the three reads. The root go.mod replaces the module
# with this directory. One adapter build therefore embeds exactly one BaSyx
# Go version.
#
# What it does, idempotently:
#   1. exports <tag> from BASYX_GO_REPO (a local clone; default: a shallow
#      clone of the upstream repository into a temp directory)
#   2. adds the shim from scripts/vendor-basyx/readapi.go.tmpl
#   3. lists the packages the shim needs (go list -deps), and copies exactly
#      those directories' non-test files, plus go.mod, go.sum and LICENSE
#   4. applies scripts/vendor-basyx/patches/*.patch in name order: fixes to
#      upstream read-path bugs the adapter cannot leave in, each with its
#      own test inside the embedded module, and runs those tests (upstream's
#      own tests are not copied, so they are the module's only tests). The
#      root `go test ./...` does not reach a nested module: re-run them with
#      `cd third_party/basyx-go-components && go test ./...`
#   5. writes VERSION (tag, commit and the patches applied)
# A BaSyx Go update is a re-run with the new tag, then `go mod tidy` in the
# repository root and a review of the dependency jumps it reports. A patch
# that no longer applies fails the run: drop it if upstream fixed the bug,
# otherwise rebase it on the new tag.

set -euo pipefail

tag="${1:-}"
[[ -n "$tag" ]] || { echo "usage: $0 <tag>" >&2; exit 2; }

cd "$(dirname "$0")/.."
root="$PWD"
dest="$root/third_party/basyx-go-components"
module="github.com/eclipse-basyx/basyx-go-components"
upstream="${BASYX_GO_UPSTREAM:-https://github.com/eclipse-basyx/basyx-go-components.git}"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

src="${BASYX_GO_REPO:-}"
if [[ -z "$src" ]]; then
  git clone --quiet --depth 1 --branch "$tag" "$upstream" "$work/clone"
  src="$work/clone"
fi
commit="$(git -C "$src" rev-parse "${tag}^{commit}")"
mkdir -p "$work/tree"
git -C "$src" -c core.autocrlf=false archive "$tag" | tar -x -C "$work/tree"

mkdir -p "$work/tree/pkg/readapi"
cp "$root/scripts/vendor-basyx/readapi.go.tmpl" "$work/tree/pkg/readapi/readapi.go"

pkgs="$(cd "$work/tree" && GOTOOLCHAIN=auto GOFLAGS=-mod=mod go list -deps ./pkg/readapi/ \
  | grep "^${module}/" | sed "s|^${module}/||" | sort)"
[[ -n "$pkgs" ]] || { echo "vendor-basyx: no packages listed" >&2; exit 1; }

rm -rf "$dest"
mkdir -p "$dest"
n=0
while read -r p; do
  mkdir -p "$dest/$p"
  # Every non-test file of the package directory, not its subdirectories:
  # go:embed targets and SQL files sit beside the code.
  for f in "$work/tree/$p"/*; do
    [[ -f "$f" ]] || continue
    case "$f" in *_test.go) continue ;; esac
    cp "$f" "$dest/$p/"
    n=$((n + 1))
  done
  # Subdirectories without Go code are go:embed targets (JSON schemas, the
  # OpenAPI document): copy them whole. A subdirectory that holds Go code is
  # a package of its own and comes in only if it is listed.
  for d in "$work/tree/$p"/*/; do
    [[ -d "$d" ]] || continue
    if [[ -z "$(find "$d" -name '*.go' -print -quit)" ]]; then
      cp -r "$d" "$dest/$p/"
      n=$((n + $(find "$d" -type f | wc -l)))
    fi
  done
done <<< "$pkgs"
cp "$work/tree/go.mod" "$work/tree/go.sum" "$work/tree/LICENSE" "$dest/"

# Patches are diffs against the repository root (a/third_party/...).
patches=()
for p in "$root"/scripts/vendor-basyx/patches/*.patch; do
  [[ -f "$p" ]] || continue
  git -C "$root" apply --whitespace=nowarn "$p" || { echo "vendor-basyx: $(basename "$p") does not apply to $tag" >&2; exit 1; }
  patches+=("$(basename "$p")")
done
if (( ${#patches[@]} > 0 )); then
  (cd "$dest" && go test ./... >/dev/null) \
    || { echo "vendor-basyx: a patch test fails on $tag; run go test ./... in $dest" >&2; exit 1; }
fi

printf 'tag=%s\ncommit=%s\nupstream=%s\npackages=%s\nfiles=%s\npatches=%s\n' \
  "$tag" "$commit" "$upstream" "$(printf '%s\n' "$pkgs" | wc -l | tr -d ' ')" "$n" \
  "$(IFS=,; echo "${patches[*]:-}")" > "$dest/VERSION"

echo "vendor-basyx: $tag ($commit), $(printf '%s\n' "$pkgs" | wc -l | tr -d ' ') packages, $n files in third_party/basyx-go-components"
