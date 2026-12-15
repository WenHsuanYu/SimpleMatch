#!/usr/bin/env bash
set -Eeuo pipefail
IFS=$'\n\t'

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
# shellcheck source=scripts/lib/local-common.sh
source "$script_dir/lib/local-common.sh"

canonical_kind_cluster="${SIMPLEMATCH_KIND_CLUSTER_NAME:-simplematch-live}"

assume_yes=false
aggressive_unused_docker=false
remove_project_build_state=true
SIMPLEMATCH_DRY_RUN=false
extra_kind_clusters=()

usage() {
  cat <<'EOF_USAGE'
Usage:
  scripts/hard-reset-local.sh [options]

Project hard reset removes only attributable SimpleMatch Local runtime state:
the canonical kind cluster, explicitly selected additional SimpleMatch clusters,
unreferenced SimpleMatch-tagged host images, and generated repository
build/evidence state. It does not manually change containerd snapshot metadata.
Deleting a verified kind cluster removes those node-local caches.

If another SimpleMatch kind cluster exists, hard reset refuses
to start until that runtime is either stopped separately or explicitly added with
--kind-cluster. This prevents shared images or generated
state from being removed underneath an unselected SimpleMatch runtime.

Daemon-wide Pack/BuildKit caches and unrelated Docker resources are preserved by
default because they cannot be reliably attributed to this repository.
Retire any legacy non-kind SimpleMatch runtime separately before resetting
shared repository-generated state; this script does not manage such runtimes.

Options:
  --yes
      Do not ask for interactive confirmation.
  --dry-run
      Print destructive commands without executing them.
  --aggressive-unused-docker
      Also remove ALL globally unused Docker containers, images, volumes,
      networks, and builder/buildx caches. This can affect other projects.
  --keep-project-build-state
      Preserve .gradle/, out/gradle-home/, out/build/, out/certification/ and
      module build/ directories.
  --kind-cluster NAME
      Additionally remove a SimpleMatch-named kind cluster. May repeat.
  -h, --help
      Show this help.
EOF_USAGE
}

while (($# > 0)); do
  case "$1" in
    --yes) assume_yes=true; shift ;;
    --dry-run) SIMPLEMATCH_DRY_RUN=true; shift ;;
    --aggressive-unused-docker) aggressive_unused_docker=true; shift ;;
    --keep-project-build-state) remove_project_build_state=false; shift ;;
    --kind-cluster)
      extra_kind_clusters+=("${2:?--kind-cluster requires a value}")
      shift 2
      ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; simplematch_die "unknown option: $1" ;;
  esac
done

simplematch_require_command docker
docker info >/dev/null 2>&1 || simplematch_die 'Docker daemon is not reachable'
[[ -d "$repo_root/.git" ]] || simplematch_die "not inside the SimpleMatch repository: $repo_root"
[[ -f "$script_dir/build-local-images.sh" ]] || simplematch_die 'repository identity check failed'

kind_clusters=("$canonical_kind_cluster")

for cluster in "${extra_kind_clusters[@]}"; do
  [[ "$cluster" == simplematch* ]] || simplematch_die "refusing non-SimpleMatch kind cluster: $cluster"
  simplematch_append_unique kind_clusters "$cluster"
done

# Shared images/build state means an unselected SimpleMatch runtime makes the
# destructive scope ambiguous. Discover from Docker labels rather than only from
# the kind CLI so broken or partially removed runtimes are still protected.
unselected_kind_clusters=()
while IFS= read -r container; do
  [[ -n "$container" ]] || continue
  cluster="$(docker inspect "$container" --format '{{index .Config.Labels "io.x-k8s.kind.cluster"}}' 2>/dev/null || true)"
  [[ "$cluster" == simplematch* ]] || continue
  simplematch_contains "$cluster" "${kind_clusters[@]}" ||
    simplematch_append_unique unselected_kind_clusters "$cluster"
done < <(docker ps -aq --filter 'label=io.x-k8s.kind.cluster')

if ((${#unselected_kind_clusters[@]} > 0)); then
  for cluster in "${unselected_kind_clusters[@]}"; do
    simplematch_warn "unselected SimpleMatch kind cluster: $cluster (add --kind-cluster $cluster to remove it)"
  done
  simplematch_die 'hard reset scope is ambiguous while unselected SimpleMatch runtimes exist'
fi

image_has_container_reference() {
  local image_reference="$1"
  [[ -n "$(docker ps -aq --filter "ancestor=${image_reference}" 2>/dev/null || true)" ]]
}

kind_cluster_has_container_reference() {
  local cluster_name="$1"
  local containers
  containers="$(docker ps -aq --filter "label=io.x-k8s.kind.cluster=${cluster_name}")" ||
    simplematch_die "cannot observe Docker containers for kind cluster: $cluster_name"
  [[ -n "$containers" ]]
}

simplematch_log 'Hard-reset plan'
printf 'Repository: %s\n' "$repo_root"
printf 'kind clusters:\n'; printf '  %s\n' "${kind_clusters[@]}"
printf 'SimpleMatch image repositories: simplematch/*, simplematch-matching:*, quickfix-gateway:*\n'
printf 'Daemon-wide unused Docker cleanup: %s\n' "$aggressive_unused_docker"

if [[ "$assume_yes" != true && "$SIMPLEMATCH_DRY_RUN" != true ]]; then
  printf 'Type exactly HARD-RESET-SIMPLEMATCH to continue: '
  read -r confirmation
  [[ "$confirmation" == HARD-RESET-SIMPLEMATCH ]] || simplematch_die 'Confirmation did not match. Nothing was removed.'
fi

simplematch_log 'Delete selected kind clusters'
current_clusters=""
if command -v kind >/dev/null 2>&1; then
  if ! current_clusters="$(kind get clusters 2>/dev/null)"; then
    simplematch_warn 'Kind cluster discovery failed. Docker ownership evidence still protects canonical deletion.'
    current_clusters=""
  fi
fi
for cluster in "${kind_clusters[@]}"; do
  [[ -n "$cluster" ]] || continue

  if [[ "$cluster" == "$canonical_kind_cluster" ]]; then
    # Canonical deletion must always cross the manager safety boundary. Docker
    # ownership evidence is checked independently from `kind get clusters` so a
    # missing/broken kind CLI cannot turn canonical nodes into generic orphans.
    if kind_cluster_has_container_reference "$cluster" || grep -Fxq "$cluster" <<<"$current_clusters"; then
      args=(delete)
      [[ "$SIMPLEMATCH_DRY_RUN" == true ]] && args+=(--dry-run)
      simplematch_run bash "$script_dir/manage-simplematch-live.sh" "${args[@]}"
    else
      simplematch_info "canonical kind cluster already absent: $cluster"
    fi
    continue
  fi

  if [[ -n "$current_clusters" ]] && grep -Fxq "$cluster" <<<"$current_clusters"; then
    simplematch_run_best_effort kind delete cluster --name "$cluster"
  fi
done

simplematch_log 'Remove orphaned containers for selected kind clusters'
while IFS= read -r container; do
  [[ -n "$container" ]] || continue
  cluster="$(docker inspect "$container" --format '{{index .Config.Labels "io.x-k8s.kind.cluster"}}' 2>/dev/null || true)"
  simplematch_contains "$cluster" "${kind_clusters[@]}" || continue
  simplematch_run docker rm --force --volumes "$container"
done < <(docker ps -aq --filter 'label=io.x-k8s.kind.cluster')

simplematch_log 'Remove unreferenced SimpleMatch host images'
image_refs=()
while IFS='|' read -r repository tag; do
  case "$repository" in
    simplematch/*|simplematch-matching|quickfix-gateway)
      [[ "$tag" == '<none>' ]] && continue
      image_reference="${repository}:${tag}"
      if image_has_container_reference "$image_reference"; then
        simplematch_warn "keeping SimpleMatch image referenced by a remaining container: $image_reference"
        continue
      fi
      image_refs+=("$image_reference")
      ;;
  esac
done < <(docker image ls --format '{{.Repository}}|{{.Tag}}')
if ((${#image_refs[@]} > 0)); then
  simplematch_run docker image rm "${image_refs[@]}"
fi

if [[ "$remove_project_build_state" == true ]]; then
  simplematch_log 'Remove repository-generated state'
  for path in \
    "$repo_root/.gradle" \
    "$repo_root/out/gradle-home" \
    "$repo_root/out/build" \
    "$repo_root/out/certification"
  do
    [[ -e "$path" ]] && simplematch_run rm -rf -- "$path"
  done
  while IFS= read -r -d '' build_dir; do
    simplematch_run rm -rf -- "$build_dir"
  done < <(find "$repo_root" -path "$repo_root/.git" -prune -o -type d -name build -print0)
fi

if [[ "$aggressive_unused_docker" == true ]]; then
  simplematch_log 'Aggressive daemon-wide unused-resource cleanup'
  simplematch_warn 'This opt-in cleanup can remove resources and builder caches owned by other projects.'
  simplematch_run docker container prune --force
  simplematch_run docker image prune --all --force
  simplematch_run docker volume prune --all --force
  simplematch_run docker network prune --force
  simplematch_run docker builder prune --all --force
  if docker buildx version >/dev/null 2>&1; then
    simplematch_run docker buildx prune --all --force
  fi
fi

if [[ "$SIMPLEMATCH_DRY_RUN" == true ]]; then
  simplematch_log 'Hard-reset dry run completed. No state was changed.'
  exit 0
fi

simplematch_log 'Verify reset'
verification_failed=false
if command -v kind >/dev/null 2>&1; then
  remaining_clusters="$(kind get clusters 2>/dev/null || true)"
  for cluster in "${kind_clusters[@]}"; do
    if grep -Fxq "$cluster" <<<"$remaining_clusters"; then
      simplematch_warn "selected kind cluster remains: $cluster"
      verification_failed=true
    fi
  done
fi
while IFS='|' read -r repository tag; do
  case "$repository" in
    simplematch/*|simplematch-matching|quickfix-gateway)
      [[ "$tag" == '<none>' ]] && continue
      image_reference="${repository}:${tag}"
      if image_has_container_reference "$image_reference"; then
        simplematch_info "Retained referenced SimpleMatch image: $image_reference"
      else
        simplematch_warn "unreferenced SimpleMatch image remains: $image_reference"
        verification_failed=true
      fi
      ;;
  esac
done < <(docker image ls --format '{{.Repository}}|{{.Tag}}')

if [[ "$remove_project_build_state" == true ]]; then
  for path in \
    "$repo_root/.gradle" \
    "$repo_root/out/gradle-home" \
    "$repo_root/out/build" \
    "$repo_root/out/certification"
  do
    if [[ -e "$path" ]]; then
      simplematch_warn "generated project path remains: $path"
      verification_failed=true
    fi
  done
fi

docker system df || true
[[ "$verification_failed" == false ]] || simplematch_die 'hard reset left residual selected SimpleMatch state'
simplematch_log 'SimpleMatch hard reset completed successfully'
