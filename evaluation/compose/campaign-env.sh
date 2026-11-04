#!/usr/bin/env bash
# Source this before every campaign run and every report render:
#
#   source evaluation/compose/campaign-env.sh
#
# It derives the adapter commit once and feeds it to the image tag and to
# every report renderer, so no table can name a different commit than the one
# that ran. It refuses to continue on a dirty tree or off the campaign tag,
# because the result JSONs record no commit and this is the only provenance.
#
# CAMPAIGN_TAG defaults to eval-2026-11. Set CAMPAIGN_ALLOW_UNTAGGED=1 for
# rehearsals; their results must not be curated into evaluation/docs/.

_root="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
CAMPAIGN_TAG="${CAMPAIGN_TAG:-eval-2026-11}"
CAMPAIGN_COMMIT="$(git -C "$_root" rev-parse --short HEAD)"

if [ -n "$(git -C "$_root" status --porcelain --untracked-files=no)" ]; then
  echo "campaign-env: working tree is dirty; results would not match ${CAMPAIGN_COMMIT}" >&2
  return 1 2>/dev/null || exit 1
fi
if [ "${CAMPAIGN_ALLOW_UNTAGGED:-}" != 1 ] &&
  [ "$(git -C "$_root" rev-parse "${CAMPAIGN_TAG}^{commit}" 2>/dev/null)" != "$(git -C "$_root" rev-parse HEAD)" ]; then
  echo "campaign-env: HEAD is not tag ${CAMPAIGN_TAG}; check it out or set CAMPAIGN_ALLOW_UNTAGGED=1 for a rehearsal" >&2
  return 1 2>/dev/null || exit 1
fi

export CAMPAIGN_COMMIT
export ADAPTER_IMAGE_VERSION="$CAMPAIGN_COMMIT"
export WRITEPATH_REPORT_ADAPTER_COMMIT="$CAMPAIGN_COMMIT"
export ORDERING_REPORT_ADAPTER_COMMIT="$CAMPAIGN_COMMIT"
export OBSERVED_CACHE_REPORT_ADAPTER_COMMIT="$CAMPAIGN_COMMIT"
echo "campaign-env: adapter commit ${CAMPAIGN_COMMIT} (${CAMPAIGN_TAG})"
