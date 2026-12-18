"""Push the Brackfast Gateway to its read-only GitHub mirror: main and the tags, nothing else.

	uv run --no-project tools/push_github_mirror.py git@github.com:OWNER/brackfast-gateway.git --dry-run
	uv run --no-project tools/push_github_mirror.py git@github.com:OWNER/brackfast-gateway.git

origin (the self-hosted server) stays the real repository; the mirror only follows it. The script refuses to run
without a GitHub URL, and when local main differs from origin/main (push to origin first, so the mirror never
gets ahead of it).

The mirror carries no personal name: on a temporary bare clone (origin's history is never touched), git filter-repo
(through uvx) makes every author, committer and tagger `IDENTITY`, and replaces the authors' names in every version
of every file (the full name, its spellings without umlauts -> `AUTHORS`, the first name alone -> `FIRST_NAME`).
The names are read from the history, so none is written in this repository. "Co-Authored-By:" lines leave the commit
messages (GitHub would list a co-author as the repository's contributor). Files in `EXCLUDE` are taken out of every
commit (the Yahoo Finance data source, removed 2026-11-30, in all its places). filter-repo gives the same commit ids
for the same input, so pushing again later needs no force.

	--replace-text FILE   more replacements (git filter-repo's expressions file)
	--keep-authors        push origin's history as it is, names included
	--force               replace the mirror's history (after IDENTITY, AUTHORS or EXCLUDE changed: commit ids change)
"""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MONOREPO = ROOT.parent                         # since 2026-12-18 this folder is part of the monorepo brackfast
PREFIX = ROOT.name                             # the folder in it; its tags there are refs/tags/<PREFIX>/<tag>
GITHUB_URL = re.compile(r"^(git@github\.com:|https://github\.com/)[\w.-]+/[\w.-]+?(\.git)?$")
REFSPECS = ["refs/heads/main:refs/heads/main", "refs/tags/*:refs/tags/*"]
IDENTITY = "Brackfast <363213632+brackfast-io@users.noreply.github.com>"     # the GitHub account brackfast-io (its no-reply address); until 2026-11-30 "Brackfast Gateway <noreply@brackfast.io>"
# commit messages without their co-author trailers (origin keeps them): GitHub lists a co-author as a contributor
STRIP_TRAILERS = (
	"lines = [l for l in message.split(b'\\n') if not l.lower().startswith(b'co-authored-by:')]\n"
	"return b'\\n'.join(lines).rstrip() + b'\\n'"
)
AUTHORS = "The Brackfast Gateway authors"
FIRST_NAME = "NAME"
# taken out of every commit: Yahoo Finance's data source (removed 2026-11-30), under the package's names over time
EXCLUDE = ["brackfast_gateway/gateway/yahoo.py", "brackfastgw/gateway/yahoo.py", "alpacagw/gateway/yahoo.py",
	"tests/test_yahoo.py"]
UMLAUTS = [{"ä": "ae", "ö": "oe", "ü": "ue", "Ä": "Ae", "Ö": "Oe", "Ü": "Ue", "ß": "ss"},
	{"ä": "a", "ö": "o", "ü": "u", "Ä": "A", "Ö": "O", "Ü": "U", "ß": "ss"}]


def git(*args: str, cwd: Path = ROOT, capture: bool = True) -> str:
	result = subprocess.run(["git", *args], cwd=cwd, text=True, check=True, encoding="utf-8",
		stdout=subprocess.PIPE if capture else None)
	return (result.stdout or "").strip()


def check_main() -> None:
	"""Local main = origin/main, after a fetch: the mirror gets exactly what the server has."""
	git("fetch", "--quiet", "--tags", "origin")
	main, upstream = git("rev-parse", "main"), git("rev-parse", "origin/main")
	if main != upstream:
		sys.exit(f"main ({main[:9]}) differs from origin/main ({upstream[:9]}): push or pull first.")


def people(repo: Path) -> tuple[set[str], set[str]]:
	"""Every name and email of the commits' authors and committers and of the tags' taggers."""
	names = set(git("log", "--all", "--format=%an%n%cn", cwd=repo).splitlines())
	emails = set(git("log", "--all", "--format=%ae%n%ce", cwd=repo).split())
	for line in git("for-each-ref", "refs/tags", "--format=%(taggername)\t%(taggeremail)", cwd=repo).splitlines():
		name, _, email = line.partition("\t")
		names.add(name)
		emails.add(email.strip("<>"))
	return {n.strip() for n in names} - {""}, emails - {""}


def replacements(names: set[str]) -> list[str]:
	"""filter-repo expressions: full names (as written and without umlauts) first, then the first names."""
	full = {spelling for name in names if " " in name
		for spelling in [name, *(name.translate(str.maketrans(table)) for table in UMLAUTS)]}
	first = {name.split()[0] for name in names if " " in name}
	lines = [f"{n}==>{AUTHORS}" for n in sorted(full, key=len, reverse=True)]
	return lines + [f"regex:\\b{re.escape(n)}\\b==>{FIRST_NAME}" for n in sorted(first)]


def split_clone(clone: Path) -> None:
	"""A bare repository at clone with this folder's history alone, as it was before the monorepo: main from
	`git subtree split` (the same commit ids as the old repository had), the tags from refs/tags/<PREFIX>/*.
	Nothing of the monorepo's other folders gets into it."""
	git("init", "--quiet", "--bare", str(clone), cwd=MONOREPO)
	split = git("subtree", "split", "--quiet", f"--prefix={PREFIX}", "main", cwd=MONOREPO)
	git("push", "--quiet", str(clone), f"{split}:refs/heads/main", f"refs/tags/{PREFIX}/*:refs/tags/*", cwd=MONOREPO)
	files = git("ls-tree", "-r", "--name-only", "main", cwd=clone).splitlines()
	if any(f.startswith(("charts/", "company/", "gateway/", "orders/")) for f in files):
		sys.exit("the split holds another folder of the monorepo: not pushed")


def rewritten_clone(work: Path, extra: Path | None) -> Path:
	"""A bare clone of ROOT without personal names; ROOT and origin stay as they are."""
	clone = work / "mirror.git"
	split_clone(clone)
	names, emails = people(clone)
	mailmap, expressions, paths = work / "mailmap", work / "replace.txt", work / "paths.txt"
	paths.write_text("".join(f"{p}\n" for p in EXCLUDE), encoding="utf-8")
	mailmap.write_text("".join(f"{IDENTITY} <{e}>\n" for e in sorted(emails)), encoding="utf-8")
	text = replacements(names)
	if extra:
		text += extra.read_text(encoding="utf-8").splitlines()
	expressions.write_text("\n".join(text) + "\n", encoding="utf-8")
	subprocess.run(["uvx", "git-filter-repo", "--force", "--mailmap", str(mailmap), "--replace-text", str(expressions),
		"--paths-from-file", str(paths), "--invert-paths", "--message-callback", STRIP_TRAILERS], cwd=clone, check=True)
	left = [n for n in people(clone)[0] if n != IDENTITY.split(" <")[0]]
	if left:
		sys.exit(f"names left in the rewritten history: {left}")
	if "co-authored-by:" in git("log", "--all", "--format=%B", cwd=clone).lower():
		sys.exit("co-author trailers left in the rewritten history")
	return clone


def main() -> None:
	parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
	parser.add_argument("url", help="the GitHub repository, git@github.com:OWNER/NAME.git or https://github.com/OWNER/NAME")
	parser.add_argument("--dry-run", action="store_true", help="show what would be pushed, push nothing")
	parser.add_argument("--replace-text", type=Path, help="more replacements: a git filter-repo expressions file")
	parser.add_argument("--keep-authors", action="store_true", help="push the history as it is, names included")
	parser.add_argument("--force", action="store_true", help="replace the mirror's history (IDENTITY or AUTHORS "
		"changed: other commit ids)")
	args = parser.parse_args()
	if not GITHUB_URL.match(args.url):
		sys.exit(f"not a GitHub repository URL: {args.url!r}")
	if args.replace_text and not args.replace_text.is_file():
		sys.exit(f"no such file: {args.replace_text}")
	if args.keep_authors and args.replace_text:
		sys.exit("--keep-authors pushes the history unchanged: no --replace-text with it")
	check_main()
	with tempfile.TemporaryDirectory(prefix="brackfastgw-mirror-") as tmp:
		if args.keep_authors:
			sys.exit("--keep-authors would publish EXCLUDE's files again: not any more")
		source = rewritten_clone(Path(tmp), args.replace_text)
		push = ["push", "--porcelain", *(["--dry-run"] if args.dry_run else []), *(["--force"] if args.force else []), args.url, *REFSPECS]
		print("git", " ".join(push), f"(from {source})")
		git(*push, cwd=source, capture=False)


if __name__ == "__main__":
	main()
