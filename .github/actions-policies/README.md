# Actions policies

This directory defines the GitHub Actions policies (workflow execution protections) that apply to this repository. They are enforced by GitHub, not by the workflows themselves, so a change here only takes effect once an organization owner applies it.

## Restrict publishing workflows

[`publishing-workflows.json`](publishing-workflows.json) is an organization-level policy that allows only members of the `@temporalio/oss-foundations` team to start the image promotion workflows, and only through `workflow_dispatch`:

- [`promote-server-image.yml`](../workflows/promote-server-image.yml)
- [`promote-admin-tools-image.yml`](../workflows/promote-admin-tools-image.yml)

Anyone else with write access, and every bot or GitHub App, is blocked from starting them. Protected environments with required reviewers remain the primary gate on what gets published; this policy controls who can start a run in the first place.

Workflow execution protections are in public preview, so the API and behavior may change.

### Applying a change

An organization owner, or a token with organization Administration (write) permission, applies the policy:

```sh
# Preview the request body and whether the policy will be created or updated.
GITHUB_TOKEN=... .github/scripts/apply-actions-policy.sh .github/actions-policies/publishing-workflows.json

# Create or update it.
GITHUB_TOKEN=... .github/scripts/apply-actions-policy.sh --apply .github/actions-policies/publishing-workflows.json
```

The script resolves `team_slug` actors to team IDs and matches the existing policy by `name`, so renaming the policy creates a new one instead of updating it.

To check the result, open **Settings → Actions → Policy insights** for the organization, which lists blocked runs.

### Changing who can publish

Add or remove people from `@temporalio/oss-foundations` to change who can publish. To allow a different team or a specific bot, add it to `allowed_actors` in the policy file and apply it. Bots such as `dependabot[bot]` are blocked unless they are listed explicitly.

### Limitations

- The policy covers only the listed entry-point workflows. The reusable [`promote-docker-image.yml`](../workflows/promote-docker-image.yml) can still be called from a new workflow on a branch; protected environments on the Docker Hub credentials close that gap.
- [`docker-build-manual.yml`](../workflows/docker-build-manual.yml) can push to the `temporaliotest` registry and [`release.yml`](../workflows/release.yml) builds release binaries; neither is covered yet.
