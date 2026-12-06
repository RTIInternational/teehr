"""Copy teehr-core's evaluation spec guide into this repo, from a pinned commit.

The guide is written in teehr-core, next to the spec. TEEHR ships a copy so ``teehr mcp``
can give it to agents (``teehr://spec/guide``) without a network call. Relative links
become GitHub links at the same commit.

    python scripts/sync_core_docs.py           # write the copy
    python scripts/sync_core_docs.py --check   # fail if the copy isn't the pinned guide

To update: move ``TEEHR_CORE_REF`` (usually to the commit the control plane pins, in
teehr-cloud-core's ``control-plane/pyproject.toml``), run it, and commit the copy.
"""

from __future__ import annotations

import posixpath
import re
import sys
import urllib.request
from pathlib import Path

TEEHR_CORE_REF = "def78b13534386b7f9085da28332411992214609"
REPO = "RTIInternational/teehr-core"
SOURCE = "docs/spec/README.md"
COPY = Path(__file__).resolve().parents[1] / "docs" / "reference" / "evaluation-spec.md"

_LINK = re.compile(r"\]\((?!https?://|#|mailto:)([^)\s]+)\)")


def relink(text: str, ref: str = TEEHR_CORE_REF) -> str:
    """Point relative links at GitHub, at ``ref``, from the source's directory."""

    def github(match: re.Match[str]) -> str:
        target, hash_, anchor = match.group(1).partition("#")
        path = posixpath.normpath(posixpath.join(posixpath.dirname(SOURCE), target))
        return f"](https://github.com/{REPO}/blob/{ref}/{path}{hash_}{anchor})"

    return _LINK.sub(github, text)


def render(ref: str = TEEHR_CORE_REF) -> str:
    """Return the copy: the pinned guide, relinked, under a note saying where it's from."""
    url = f"https://raw.githubusercontent.com/{REPO}/{ref}/{SOURCE}"
    with urllib.request.urlopen(url, timeout=30) as resp:
        text = resp.read().decode()
    note = (
        f"<!-- Copied from {REPO} {SOURCE} at {ref} by scripts/sync_core_docs.py: "
        "edit it there. -->\n\n"
    )
    return note + relink(text, ref)


def main(argv: list[str]) -> int:
    """Write the copy, or with ``--check``, compare it."""
    fresh = render()
    if "--check" in argv:
        if not COPY.exists() or COPY.read_text() != fresh:
            print(f"{COPY} isn't teehr-core's guide at {TEEHR_CORE_REF[:7]}: run "
                  "python scripts/sync_core_docs.py and commit it", file=sys.stderr)  # fmt: skip
            return 1
        return 0
    COPY.parent.mkdir(parents=True, exist_ok=True)
    COPY.write_text(fresh)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
