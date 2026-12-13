# Contributing to indimq-python

## Before you push

```sh
ruff check . && ruff format --check . && mypy src
INDIMQ_BIN=/path/to/indimqd pytest -q      # integration tests against a real broker
```

## Branches

Work on a branch from `main`, named `<type>/<short-topic>` in lower case with hyphens:

| Type | For | Example |
| --- | --- | --- |
| `feat/` | new behaviour | `feat/tcp-socket-options` |
| `fix/` | bug fixes | `fix/retained-delete-qos2` |
| `perf/` | speed or memory | `perf/topic-trie-alloc` |
| `refactor/` | no behaviour change | `refactor/listener-bind` |
| `docs/` | documentation only | `docs/footprint-table` |
| `test/` | tests only | `test/cli-retained` |
| `ci/`, `build/` | pipelines, packaging | `ci/release-signing` |
| `chore/` | everything else, releases | `chore/release-v0.2.0` |

`main` is protected: changes land through pull requests with green checks.

## Commits

[Conventional Commits](https://www.conventionalcommits.org/), signed off:

```
type(scope): summary in the imperative, lower case, no full stop

Why the change is needed and what it does, wrapped at 72 columns.

Closes #123
Signed-off-by: Your Name <you@example.com>
```

- `git commit -s` adds the `Signed-off-by` line ([DCO](https://developercertificate.org/)); a check enforces it.
- Types: `feat`, `fix`, `perf`, `refactor`, `docs`, `test`, `build`, `ci`, `chore`, `revert`.
- A breaking change gets `!` (`feat(config)!: rename listeners.tls`) and a `BREAKING CHANGE:` footer.
- Scopes are optional: `client`, `sparkplug`, `mqttsn`, `asyncio`, `packaging`.

## Pull requests

- The PR title follows the commit format; PRs are **squash-merged**, so the title becomes the commit on `main`.
- Fill in the template: what and why, how it was tested.
- `feat`, `fix` and `perf` PRs add a line under `[Unreleased]` in `CHANGELOG.md` (or carry the `skip-changelog` label).
- Checks that must pass: ruff, ruff format, mypy, pytest on Python 3.10 to 3.13 against a real IndiMQ broker, package build, PR checks.

Releases are described in [RELEASING.md](RELEASING.md).

## Legal

By submitting a contribution you agree it is dual licensed under MIT OR Apache-2.0, without additional terms.

Security issues: report them privately as described in the IndiMQ repository's `SECURITY.md`.
