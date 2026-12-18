# GitHub mirror

The repository's home is the self-hosted server (origin). GitHub has a read-only copy,
https://github.com/brackfast/brackfast-gateway (online since 2026-11-21; until 2026-11-25
brackfast/alpaca-gateway, which GitHub now redirects), so people can find, read, star and link the
gateway. Nothing is committed on GitHub; it only follows origin.

- `tools/push_github_mirror.py URL [--dry-run]`: pushes main and the tags without personal names (below), refuses a
  non-GitHub URL and a main that differs from origin/main.
- `.github/workflows/close-prs.yml`: closes pull requests and issues with a pointer to the feedback form.
- The README's first lines say it is a read-only mirror.

## Since 2026-12-18: a folder of the monorepo

On the self-hosted server this folder is now part of one repository with the other Brackfast programs. The script
takes the folder's history out of it with `git subtree split` (the same commits as before, so the mirror goes on
without a force push) and its tags from `refs/tags/<folder>/*`; nothing of the other folders reaches GitHub. The root's
`tools/push_mirrors.py` pushes both mirrors, the Brackfast Gateway's and Brackfast Orders'.

## Updating the mirror

After pushing to origin (every release, or whenever GitHub should catch up):

```
uv run --no-project tools/push_github_mirror.py https://github.com/brackfast/brackfast-gateway.git
```

It signs in through git's credential helper. Here that is the Git Credential Manager; with the `gh` CLI signed in
instead, put `gh auth git-credential` in front for this one command:

```
GIT_CONFIG_COUNT=2 GIT_CONFIG_KEY_0=credential.https://github.com.helper GIT_CONFIG_VALUE_0= \
GIT_CONFIG_KEY_1=credential.https://github.com.helper GIT_CONFIG_VALUE_1='!gh auth git-credential' \
uv run --no-project tools/push_github_mirror.py https://github.com/brackfast/brackfast-gateway.git
```

## Author name in the history

Origin's commits carry the author's name and email, and older versions of `LICENSE` and `brackfastgw/gateway/about.py`
the name in the copyright line. The mirror is rewritten on a temporary clone (origin never is): every author,
committer and tagger becomes the GitHub account brackfast-io (its no-reply address, `IDENTITY`; since 2026-11-30, before
`Brackfast Gateway <noreply@brackfast.io>`), `Co-Authored-By:` lines leave the commit messages (GitHub would list a
co-author as a contributor), and the authors' names, read from the history,
are replaced in every version of every file (full name -> "The Brackfast Gateway authors", first name -> "NAME"). No
name is written in the repository for this. Files in `EXCLUDE` are taken out of every commit: the Yahoo Finance data
source (`yahoo.py`, `test_yahoo.py`), removed on 2026-11-30, whose legal footing was unclear; the mirror's history was
replaced that day (`--force`) so it shows them nowhere. The mirror's commit ids differ from origin's but stay the same on every
push, so no push needs force; except after IDENTITY or AUTHORS changed (`--force`: done once on
2026-11-25, for the rename to the Brackfast Gateway, which also changed the tags' ids). `--replace-text FILE` adds replacements; `--keep-authors` pushes the history unchanged.
Checked 2026-11-21 on a fresh clone from GitHub: 33 commits, tags v0.1.0 to v0.3.0, no name or email in files,
messages or identities.

## The GitHub side

- Organisation `brackfast` (member list private), repository public; Issues, Wiki, Projects and Discussions off.
  Pull requests cannot be switched off; the workflow closes them.
- Description: "Local gateway between trading apps and brokers / market data (Alpaca, a simulated account):
  speaks a small msgpack-over-WebSocket protocol." Website https://brackfast.io; topics alpaca,
  trading, websocket, msgpack, gateway, python.
- The workflow checked 2026-11-21 in a private throwaway repository: a pull request was closed within seconds with
  the message (not tested on the mirror itself, where a test pull request would stay visible).
