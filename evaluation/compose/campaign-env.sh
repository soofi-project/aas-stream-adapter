#!/usr/bin/env bash
# Source this before every campaign run and every report render:
#
#   source evaluation/compose/campaign-env.sh
#
# It takes the adapter commit from the campaign tag, not from HEAD, and feeds
# it to the image tag and to every report renderer, so no table can name a
# different commit than the one that ran. Curating results commits files under
# evaluation/docs/ and moves HEAD past the tag; that is allowed. Any other
# difference from the tag, committed or not, is refused, because the result
# JSONs record the commit only through CAMPAIGN_COMMIT (see WriteResult).
#
# CAMPAIGN_TAG defaults to eval-2026-11. Set CAMPAIGN_ALLOW_UNTAGGED=1 for
# rehearsals (the commit is then HEAD); their results must not be curated into
# evaluation/docs/.

_root="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
CAMPAIGN_TAG="${CAMPAIGN_TAG:-eval-2026-11}"

if [ "${CAMPAIGN_ALLOW_UNTAGGED:-}" = 1 ]; then
  CAMPAIGN_COMMIT="$(git -C "$_root" rev-parse --short HEAD)"
else
  if ! CAMPAIGN_COMMIT="$(git -C "$_root" rev-parse --short "${CAMPAIGN_TAG}^{commit}" 2>/dev/null)"; then
    echo "campaign-env: tag ${CAMPAIGN_TAG} not found; set CAMPAIGN_ALLOW_UNTAGGED=1 for a rehearsal" >&2
    return 1 2>/dev/null || exit 1
  fi
  if ! git -C "$_root" diff --quiet "${CAMPAIGN_TAG}" -- . ':!evaluation/docs'; then
    echo "campaign-env: tree differs from ${CAMPAIGN_TAG} outside evaluation/docs; results would not match ${CAMPAIGN_COMMIT}" >&2
    return 1 2>/dev/null || exit 1
  fi
fi

export CAMPAIGN_COMMIT
export ADAPTER_IMAGE_VERSION="$CAMPAIGN_COMMIT"
export WRITEPATH_REPORT_ADAPTER_COMMIT="$CAMPAIGN_COMMIT"
export ORDERING_REPORT_ADAPTER_COMMIT="$CAMPAIGN_COMMIT"
export OBSERVED_CACHE_REPORT_ADAPTER_COMMIT="$CAMPAIGN_COMMIT"
echo "campaign-env: adapter commit ${CAMPAIGN_COMMIT}"
