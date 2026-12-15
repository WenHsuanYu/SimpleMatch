#!/usr/bin/env bash
set -Eeuo pipefail
IFS=$'\n\t'
trap 'printf "Local image build contract failed at line %s\n" "$LINENO" >&2' ERR

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/local-image-inventory.sh
source "$script_dir/lib/local-image-inventory.sh"
inventory_expected="$(mktemp "${TMPDIR:-/tmp}/simplematch-image-inventory-expected.XXXXXX")"
inventory_actual="$(mktemp "${TMPDIR:-/tmp}/simplematch-image-inventory-actual.XXXXXX")"
trap 'rm -f "$inventory_expected" "$inventory_actual"' EXIT

# Verify the current inventory and its public selection boundaries.
simplematch_local_image_inventory_validate
simplematch_local_image_tag_validate local
simplematch_local_image_inventory_emit local >"$inventory_expected"
bash "$script_dir/build-local-images.sh" --tag local --list >"$inventory_actual"
cmp -s "$inventory_expected" "$inventory_actual" || {
  printf '%s\n' 'build --list drifted from the canonical local image inventory' >&2
  exit 1
}
unified_dry_run="$(bash "$script_dir/build-local-images.sh" --tag local --service unified-market-data --dry-run)"
[[ "$unified_dry_run" == *'Dockerfile.unified-market-data'* ]]
[[ "$unified_dry_run" == *'simplematch/unified-market-data:local'* ]]
if simplematch_local_image_tag_validate 'bad/tag' >/dev/null 2>&1; then
  printf '%s\n' 'invalid local image tag unexpectedly accepted' >&2
  exit 1
fi
assert_invalid_inventory_entry() {
  local -a SIMPLEMATCH_LOCAL_IMAGE_INVENTORY=("${SIMPLEMATCH_LOCAL_IMAGE_INVENTORY[@]}" "$1")
  if simplematch_local_image_inventory_validate >/dev/null 2>&1; then
    printf '%s\n' "$2" >&2
    exit 1
  fi
}
assert_invalid_inventory_entry 'native|matching|deploy/docker/Dockerfile.other|simplematch/other' \
  'duplicate canonical inventory service unexpectedly accepted'
assert_invalid_inventory_entry 'native|extra|deploy/docker/Dockerfile.extra|simplematch/extra|unexpected' \
  'five-field canonical inventory entry unexpectedly accepted'
boot_override_dry_run="$(SIMPLEMATCH_BOOT_RUN_IMAGE=local/paketo-run:amd64 \
  "$script_dir/build-local-images.sh" --dry-run --service account-service)"
grep -Fq -- '--runImage=local/paketo-run:amd64' <<<"$boot_override_dry_run"
grep -Fq -- '--pullPolicy=IF_NOT_PRESENT' <<<"$boot_override_dry_run"

printf '%s\n' 'Local image build inventory contracts passed.'
