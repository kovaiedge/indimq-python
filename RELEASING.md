# Releasing indimq-python

Versions follow [SemVer](https://semver.org/). Releases are cut from `main` by pushing a signed tag `vX.Y.Z`;
the [release workflow](.github/workflows/release.yml) does the rest. A tag with a suffix (`v0.3.0-rc.1`) makes a
pre-release.

1. Branch: `git switch -c chore/release-vX.Y.Z`.
2. Set the version: `version` in `pyproject.toml`.
3. In `CHANGELOG.md`, rename `[Unreleased]` to `[X.Y.Z] - YYYY-MM-DD` and add a new empty `[Unreleased]` above it.
4. Commit and open a PR titled `chore(release): vX.Y.Z`:
   `git commit -sam "chore(release): vX.Y.Z" && git push -u origin HEAD`.
5. When it is merged: `git switch main && git pull && git tag -s vX.Y.Z -m "indimq-python vX.Y.Z" && git push origin vX.Y.Z`
   (`-a` instead of `-s` if you do not sign tags).
6. Watch the release workflow. It checks that the tag matches the version, then builds the sdist and wheel, checks them with twine, publishes to PyPI with trusted publishing (no token), and makes a GitHub release with the files, SHA256SUMS and signed provenance.


## One-time setup

- **PyPI trusted publisher**: on pypi.org, add a publisher for this repository, workflow `release.yml`, environment `pypi`.
- **Environment** `pypi` in the repository settings (add required reviewers to approve each release).
- **Branch protection** on `main`; label `skip-changelog`.

