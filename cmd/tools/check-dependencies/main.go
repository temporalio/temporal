// check-dependencies validates that key Go module dependencies (go.temporal.io/api
// and go.temporal.io/sdk) meet version policies for the PR's base branch:
//
//   - release/* branches: dependencies must be tagged semver releases.
//   - cloud/* branches: as release/*, except that go.temporal.io/api may also be
//     a pseudo-version whose commit carries a release tag, since that still
//     corresponds to a tagged release even though go.mod does not name it.
//   - main: tagged releases are accepted; pseudo-versions must reference a commit
//     on the dependency's default branch.
//   - Other branches: no policy enforced.
//
// Prereleases never count as releases on release/* or cloud/*, whether named
// directly in go.mod or reached through a pseudo-version.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
	"golang.org/x/mod/semver"
)

const defaultGoModPath = "go.mod"

type moduleSpec struct {
	modulePath    string
	repoURL       string
	defaultBranch string
}

// apiModulePath is the only module whose cloud/* policy accepts a
// pseudo-version on a tagged commit, and the only one an api-go release can be
// planned for. There is no equivalent automation for the SDK, so it keeps the
// strict rule.
const apiModulePath = "go.temporal.io/api"

var knownModules = []moduleSpec{
	{
		modulePath:    apiModulePath,
		repoURL:       "https://github.com/temporalio/api-go.git",
		defaultBranch: "main",
	},
	{
		modulePath:    "go.temporal.io/sdk",
		repoURL:       "https://github.com/temporalio/sdk-go.git",
		defaultBranch: "main",
	},
}

const (
	modeCheck          = "check"
	modePlanAPIRelease = "plan-api-release"
)

const (
	releaseBranchPrefix = "release/"
	cloudBranchPrefix   = "cloud/"
	mainBranch          = "main"
)

// rcBranchMarker identifies a release candidate cut of a cloud branch, as in
// cloud/v1.33.0-165-rc.20261014113044 for cloud/v1.33.0-165. Candidates are cut
// daily and discarded, so they are subject to the same dependency policy but do
// not create api-go releases of their own.
const rcBranchMarker = "-rc."

func main() {
	mode := flag.String("mode", modeCheck,
		`Either "check", to validate go.mod against the base branch's policy, or `+
			`"plan-api-release", to decide whether a cloud branch needs an api-go release`)
	baseBranch := flag.String("base-branch", "", "Branch the policy applies to (e.g. main, release/v1.31, cloud/v1.32.0-163)")
	goModPath := flag.String("go-mod", defaultGoModPath, "Path to go.mod")
	baseGoModPath := flag.String("base-go-mod", "",
		"Path to the base branch's go.mod. On main, a dependency pinned there at the same version "+
			"is not checked for having been released since, so a new release elsewhere does not fail "+
			"every pull request")
	flag.Parse()

	// Checked before reading go.mod so that a missing flag is reported as
	// such rather than as whatever go.mod problem happens to come first.
	branch := strings.TrimSpace(*baseBranch)
	if branch == "" {
		fmt.Fprintln(os.Stderr, "Error: base branch is required; pass --base-branch")
		os.Exit(1)
	}

	modFile, err := readGoMod(strings.TrimSpace(*goModPath))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	var baseModFile *modfile.File
	if basePath := strings.TrimSpace(*baseGoModPath); basePath != "" {
		baseModFile, err = readGoMod(basePath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	var runErr error
	switch *mode {
	case modeCheck:
		runErr = runCheck(ctx, branch, modFile, baseModFile)
	case modePlanAPIRelease:
		runErr = runPlanAPIRelease(ctx, branch, modFile)
	default:
		runErr = fmt.Errorf("unknown mode %q; want %q or %q", *mode, modeCheck, modePlanAPIRelease)
	}

	if runErr != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", runErr)
		os.Exit(1)
	}
}

func readGoMod(path string) (*modfile.File, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read %s: %w", path, err)
	}
	f, err := modfile.Parse(path, data, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to parse %s: %w", path, err)
	}
	return f, nil
}

// runCheck validates modFile against branch's policy. baseModFile is the
// branch's own go.mod, or nil when it is not known.
func runCheck(ctx context.Context, branch string, modFile, baseModFile *modfile.File) error {
	switch {
	case strings.HasPrefix(branch, releaseBranchPrefix):
		return validateReleaseBranch(modFile)
	case strings.HasPrefix(branch, cloudBranchPrefix):
		return validateCloudBranch(ctx, modFile)
	case branch == mainBranch:
		return validateMainBranch(ctx, modFile, baseModFile)
	default:
		fmt.Printf("No dependency policy for base branch %q; skipping validation\n", branch)
		return nil
	}
}

func validateReleaseBranch(modFile *modfile.File) error {
	var failures []string
	for _, mod := range knownModules {
		if err := validateTaggedModule(modFile, mod); err != nil {
			failures = append(failures, err.Error())
		}
	}

	if len(failures) > 0 {
		return fmt.Errorf("release dependency validation failed:\n  - %s", strings.Join(failures, "\n  - "))
	}

	fmt.Println("All required dependencies use tagged releases")
	return nil
}

// validateTaggedModule requires that mod resolve to a tagged semver release
// named directly in go.mod. A prerelease is not a release, so it does not
// satisfy this however it is spelled.
func validateTaggedModule(modFile *modfile.File, mod moduleSpec) error {
	modVersion, ok := findRequiredModuleVersion(modFile, mod.modulePath)
	if !ok {
		return fmt.Errorf("%s: dependency not found in go.mod", mod.modulePath)
	}

	version := modVersion.Version
	if !semver.IsValid(version) || module.IsPseudoVersion(version) || semver.Prerelease(version) != "" {
		return fmt.Errorf("%s: version %q must be a tagged semver release", mod.modulePath, version)
	}

	fmt.Printf("  - %s@%s (ok)\n", mod.modulePath, version)
	return nil
}

// validateCloudBranch enforces the cloud/* policy. It matches release/* except
// for apiModulePath, which may also be a pseudo-version whose commit carries a
// release tag: the requirement is that the version in use have a tag, not that
// go.mod name it, and RE automation creates that tag.
func validateCloudBranch(ctx context.Context, modFile *modfile.File) error {
	var failures []string
	for _, mod := range knownModules {
		var err error
		if mod.modulePath == apiModulePath {
			err = validateCloudModule(ctx, modFile, mod)
		} else {
			err = validateTaggedModule(modFile, mod)
		}
		if err != nil {
			failures = append(failures, err.Error())
		}
	}

	if len(failures) > 0 {
		return fmt.Errorf("cloud branch dependency validation failed:\n  - %s", strings.Join(failures, "\n  - "))
	}

	fmt.Println("All required dependencies correspond to tagged releases")
	return nil
}

func validateCloudModule(
	ctx context.Context,
	modFile *modfile.File,
	mod moduleSpec,
) error {
	modVersion, ok := findRequiredModuleVersion(modFile, mod.modulePath)
	if !ok {
		return fmt.Errorf("%s: dependency not found in go.mod", mod.modulePath)
	}
	version := modVersion.Version

	if !semver.IsValid(version) {
		return fmt.Errorf("%s: version %q is not valid semver", mod.modulePath, version)
	}

	if !module.IsPseudoVersion(version) {
		// A prerelease is not a release, so it does not satisfy the
		// requirement even though it is a tag. releaseTagsAt excludes them for
		// the same reason, and the two paths have to agree.
		if semver.Prerelease(version) != "" {
			return fmt.Errorf("%s: version %q is a prerelease, not a release", mod.modulePath, version)
		}
		fmt.Printf("  - %s@%s is a tagged release (ok)\n", mod.modulePath, version)
		return nil
	}

	shortHash, err := module.PseudoVersionRev(version)
	if err != nil {
		return fmt.Errorf("%s@%s: failed to parse pseudo-version revision: %v", mod.modulePath, version, err)
	}

	tags, err := releaseTagsForCommit(ctx, mod, shortHash)
	if err != nil {
		return fmt.Errorf("%s@%s: failed to list tags for commit %s: %v", mod.modulePath, version, shortHash, err)
	}

	if len(tags) == 0 {
		return fmt.Errorf("%s@%s: commit %s has no release tag in %s; a cloud release requires a tagged version",
			mod.modulePath, version, shortHash, mod.repoURL)
	}

	fmt.Printf("  - %s@%s pins commit %s, tagged %s (ok)\n",
		mod.modulePath, version, shortHash, strings.Join(tags, ", "))
	return nil
}

// remoteTags maps every tag in mod's repository to the commit it points at,
// using a single `git ls-remote --tags` rather than a clone.
//
// An annotated tag appears twice: refs/tags/<name> resolves to the tag object,
// and refs/tags/<name>^{} to the commit it points at. Only the latter is a
// commit, so it wins.
func remoteTags(ctx context.Context, mod moduleSpec) (map[string]string, error) {
	out, err := exec.CommandContext(ctx, "git", "ls-remote", "--tags", mod.repoURL).Output()
	if err != nil {
		return nil, fmt.Errorf("git ls-remote --tags failed: %w", err)
	}

	commits := make(map[string]string) // tag name -> commit sha
	for line := range strings.SplitSeq(string(out), "\n") {
		sha, ref, found := strings.Cut(strings.TrimSpace(line), "\t")
		if !found {
			continue
		}
		name := strings.TrimPrefix(ref, "refs/tags/")
		if name == ref {
			continue
		}
		if deref, ok := strings.CutSuffix(name, "^{}"); ok {
			commits[deref] = sha
			continue
		}
		if _, seen := commits[name]; !seen {
			commits[name] = sha
		}
	}
	return commits, nil
}

// releaseTagsAt returns the semver release tags pointing at the commit named by
// shortHash, which may be abbreviated. Prereleases are excluded: they do not
// satisfy the requirement that the version correspond to a release.
func releaseTagsAt(tags map[string]string, shortHash string) []string {
	var found []string
	for name, sha := range tags {
		if !strings.HasPrefix(sha, shortHash) {
			continue
		}
		if !semver.IsValid(name) || semver.Prerelease(name) != "" {
			continue
		}
		found = append(found, name)
	}
	slices.Sort(found)
	return found
}

// tagContains reports whether the commit tag points at, per tags, has rev in
// its history. A pseudo-version's commit that an existing release contains can
// never be released itself: the tag its pseudo-version names is taken, and any
// later tag would claim to supersede a release it predates.
func tagContains(ctx context.Context, mod moduleSpec, tags map[string]string, tag, rev string) (bool, error) {
	tagSHA, ok := tags[tag]
	if !ok {
		return false, nil
	}
	// The tag can be on any branch, so fetch them all.
	contains, err := isAncestor(ctx, mod.repoURL, "", rev, tagSHA)
	if err != nil {
		return false, fmt.Errorf("failed to check whether %s contains %s: %w", tag, rev, err)
	}
	return contains, nil
}

func releaseTagsForCommit(ctx context.Context, mod moduleSpec, shortHash string) ([]string, error) {
	tags, err := remoteTags(ctx, mod)
	if err != nil {
		return nil, err
	}
	return releaseTagsAt(tags, shortHash), nil
}

// validateMainBranch checks modFile against main's policy. baseModFile is
// main's own go.mod, or nil when it is not known; see validateMainModule.
func validateMainBranch(
	ctx context.Context,
	modFile *modfile.File,
	baseModFile *modfile.File,
) error {
	var failures []string
	for _, mod := range knownModules {
		if err := validateMainModule(ctx, modFile, baseModFile, mod); err != nil {
			failures = append(failures, err.Error())
		}
	}

	if len(failures) > 0 {
		return fmt.Errorf("main branch dependency validation failed:\n  - %s", strings.Join(failures, "\n  - "))
	}

	fmt.Println("All required dependencies are valid for main branch")
	return nil
}

// validateMainModule checks one dependency against main's policy.
//
// The API module is also checked for a pseudo-version pin whose commit an
// existing api-go release already contains. Cloud branches are cut from main
// and must pin a tagged api-go release, and such a commit can never get a tag
// of its own: the tag its pseudo-version names is taken, and any higher tag
// would carry an older api-go than the release it claims to follow. So it is
// caught here rather than when the next release candidate is cut. A release
// can be tagged at any time, though, and failing every pull request until
// someone bumps the pin would block unrelated work, so the check applies only
// when the pin differs from baseModFile's. With baseModFile nil it always
// applies.
func validateMainModule(
	ctx context.Context,
	modFile *modfile.File,
	baseModFile *modfile.File,
	mod moduleSpec,
) error {
	modVersion, ok := findRequiredModuleVersion(modFile, mod.modulePath)
	if !ok {
		return fmt.Errorf("%s: dependency not found in go.mod", mod.modulePath)
	}
	version := modVersion.Version

	fmt.Printf("Found %s version: %s\n", mod.modulePath, version)

	if !module.IsPseudoVersion(version) {
		if !semver.IsValid(version) {
			return fmt.Errorf("%s@%s: not a valid semver tag", mod.modulePath, version)
		}
		fmt.Printf("  - %s@%s is a tagged release (ok)\n", mod.modulePath, version)
		return nil
	}

	shortHash, err := module.PseudoVersionRev(version)
	if err != nil {
		return fmt.Errorf("%s@%s: failed to parse pseudo-version revision: %v", mod.modulePath, version, err)
	}

	onDefault, err := resolveModuleOriginForSpec(ctx, mod, shortHash)
	if err != nil {
		return fmt.Errorf("%s@%s: failed to resolve module origin: %v", mod.modulePath, version, err)
	}

	if !onDefault {
		return fmt.Errorf("%s@%s: commit %s is not on the default branch (%s) of %s",
			mod.modulePath, version, shortHash, mod.defaultBranch, mod.repoURL)
	}

	fmt.Printf("  - %s@%s is on %s (ok)\n", mod.modulePath, version, mod.defaultBranch)

	if mod.modulePath != apiModulePath {
		return nil
	}
	if baseModFile != nil {
		if baseVersion, ok := findRequiredModuleVersion(baseModFile, mod.modulePath); ok && baseVersion.Version == version {
			fmt.Printf("  - %s@%s is unchanged from the base branch; not checking for a later release\n",
				mod.modulePath, version)
			return nil
		}
	}

	// A pseudo-version with no release tag to propose (no reachable tag, or a
	// prerelease base) is allowed on main, so there is nothing to check.
	rel, err := derivePseudoRelease(version)
	if err != nil {
		return nil
	}
	tags, err := remoteTags(ctx, mod)
	if err != nil {
		return fmt.Errorf("%s@%s: failed to list tags for %s: %v", mod.modulePath, version, mod.repoURL, err)
	}
	released, err := tagContains(ctx, mod, tags, rel.tag, rel.rev)
	if err != nil {
		return fmt.Errorf("%s@%s: %v", mod.modulePath, version, err)
	}
	if released {
		return fmt.Errorf("%s@%s: commit %s is already released as part of %s; pin %s@%s or later instead",
			mod.modulePath, version, rel.rev, rel.tag, mod.modulePath, rel.tag)
	}
	return nil
}

func findRequiredModuleVersion(modFile *modfile.File, modulePath string) (module.Version, bool) {
	for _, req := range modFile.Require {
		if req.Mod.Path == modulePath {
			return req.Mod, true
		}
	}
	return module.Version{}, false
}

// resolveModuleOriginForSpec reports whether shortHash is reachable from the
// default branch of mod's repository.
func resolveModuleOriginForSpec(ctx context.Context, mod moduleSpec, shortHash string) (bool, error) {
	return isAncestor(ctx, mod.repoURL, mod.defaultBranch, shortHash, "refs/heads/"+mod.defaultBranch)
}

// isAncestor reports whether ancestor is reachable from (or equal to)
// descendant in the repository at repoURL. Both may be any revision git
// accepts, including abbreviated hashes.
//
// It runs two git commands:
//
//  1. git clone --bare --filter=blob:none [--single-branch --branch <branch>] <repoURL> <tmpDir>
//     --bare: clone without a working tree; only the git object store and refs
//     are written to tmpDir.
//     --filter=blob:none: partial clone — fetch commits and trees but skip file
//     blobs entirely, since we only need commit graph reachability.
//     --single-branch --branch <branch>: fetch only that branch, when every
//     commit of interest is on it. With branch empty, every branch and tag is
//     fetched, so a commit anywhere in the repository can be found.
//
//  2. git -C <tmpDir> merge-base --is-ancestor <ancestor> <descendant>
//     -C <tmpDir>: run in the cloned bare repo.
//     merge-base --is-ancestor: tests reachability rather than finding a common
//     ancestor — exits 0 if <ancestor> is an ancestor of (or equal to)
//     <descendant>, exits 1 if it is not.
//     Any other exit code indicates an error (e.g. the object does not exist).
func isAncestor(ctx context.Context, repoURL, branch, ancestor, descendant string) (bool, error) {
	tmpRepo, err := os.MkdirTemp("", "check-dependencies-*")
	if err != nil {
		return false, fmt.Errorf("failed to create temp repo dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpRepo) }()

	cloneArgs := []string{"clone", "--bare", "--filter=blob:none"}
	if branch != "" {
		cloneArgs = append(cloneArgs, "--single-branch", "--branch", branch)
	}
	cloneArgs = append(cloneArgs, repoURL, tmpRepo)
	out, err := exec.CommandContext(ctx, "git", cloneArgs...).CombinedOutput()
	if err != nil {
		return false, fmt.Errorf("git clone failed: %w: %s", err, strings.TrimSpace(string(out)))
	}

	out, err = exec.CommandContext(ctx, "git", "-C", tmpRepo, "merge-base", "--is-ancestor", ancestor, descendant).CombinedOutput()
	if err == nil {
		return true, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	fmt.Printf("git merge-base --is-ancestor output: %s\n", strings.TrimSpace(string(out)))
	return false, fmt.Errorf("git merge-base --is-ancestor failed: %w", err)
}
