"""Adopter documentation shipped inside the keelflow package.

`python -m keelflow.adoption` prints the directory containing the
adopter docs (quickstart, decision guide, reference, recovery). These
are the same files as the repository's canonical copies — one source
of truth, readable both from a checkout and from an installed wheel.
"""
from pathlib import Path

DOCS_DIR = Path(__file__).parent


def main() -> None:  # python -m keelflow.adoption
    print(DOCS_DIR)
    for f in sorted(DOCS_DIR.glob("*.md")):
        print(f"  {f.name}")


if __name__ == "__main__":
    main()
