#!/usr/bin/env bash
# Create or update the organization Actions policy that restricts who can
# start publishing workflows, from .github/actions-policies/*.json.
#
# Team actors are written by slug in the policy file and resolved to team IDs
# here, because the REST API only accepts numeric IDs.

set -euo pipefail

readonly API_VERSION=2026-03-10

usage() {
  cat <<EOF
Usage: ${0##*/} [-hv] [--apply] POLICY_FILE

Resolve team slugs in POLICY_FILE and create or update the matching
organization Actions policy (matched by name).

Without --apply, print the request body and the action that would be taken.

  --apply  Create or update the policy.
  -h       Show this message and exit.
  -v       Enable shell tracing.

Required environment:
  GITHUB_TOKEN  token with organization Administration (write) permission

Optional environment:
  GITHUB_ORG      organization, defaults to temporalio
  GITHUB_API_URL  defaults to https://api.github.com
EOF
}

apply=false
policy_file=""
while (($#)); do
  case "$1" in
    --apply) apply=true ;;
    -h) usage; exit 0 ;;
    -v) set -x ;;
    -*) usage >&2; exit 2 ;;
    *) policy_file="$1" ;;
  esac
  shift
done

if [[ -z "${policy_file}" ]]; then
  usage >&2
  exit 2
fi

: "${GITHUB_TOKEN:?GITHUB_TOKEN is required}"
readonly org="${GITHUB_ORG:-temporalio}"
readonly api="${GITHUB_API_URL:-https://api.github.com}"

gh_api() {
  local method="$1" path="$2"
  shift 2
  curl --fail-with-body --silent --show-error --location \
    --request "${method}" \
    --header "Accept: application/vnd.github+json" \
    --header "Authorization: Bearer ${GITHUB_TOKEN}" \
    --header "X-GitHub-Api-Version: ${API_VERSION}" \
    "$@" "${api}${path}"
}

# Replace each {"type":"Team","team_slug":...} actor with {"type":"Team","id":...}.
body="$(jq -c . "${policy_file}")"
while IFS= read -r slug; do
  [[ -n "${slug}" ]] || continue
  team_id="$(gh_api GET "/orgs/${org}/teams/${slug}" | jq -er .id)"
  body="$(jq -c --arg slug "${slug}" --argjson id "${team_id}" '
    (.rules[] | select(.type == "restrict_actions_actors")
      | .parameters.allowed_actors[] | select(.team_slug == $slug))
      |= {type: "Team", id: $id}' <<<"${body}")"
done < <(jq -r '.rules[] | select(.type == "restrict_actions_actors")
  | .parameters.allowed_actors[] | .team_slug // empty' <<<"${body}")

name="$(jq -er .name <<<"${body}")"

existing_id=""
page=1
while :; do
  resp="$(gh_api GET "/orgs/${org}/actions/policies?per_page=100&page=${page}&has_parents=false")"
  existing_id="$(jq -r --arg name "${name}" \
    '[.policies[] | select(.name == $name) | .id][0] // empty' <<<"${resp}")"
  count="$(jq '.policies | length' <<<"${resp}")"
  if [[ -n "${existing_id}" || "${count}" -lt 100 ]]; then
    break
  fi
  page=$((page + 1))
done

if [[ -n "${existing_id}" ]]; then
  method=PUT
  path="/orgs/${org}/actions/policies/${existing_id}"
else
  method=POST
  path="/orgs/${org}/actions/policies"
fi

if [[ "${apply}" != true ]]; then
  echo "Would ${method} ${path}:"
  jq . <<<"${body}"
  exit 0
fi

gh_api "${method}" "${path}" --data "${body}" | jq '{id, name, enforcement, conditions, rules}'
