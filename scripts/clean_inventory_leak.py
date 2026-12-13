#!/usr/bin/env python3
"""List (and optionally write a cleaned copy of) what inventory-md leaked into ean-db.json.

``inventory-md parse`` used to push each inventory line as it stood:

* its text as the product name (until its fix of 2026-12-13), so notes about
  where an item was moved, its condition or why it was bought became part of
  the name, often in place of a proper one;
* ``mass:600g/3``, the inventory's total/count form, as the quantity (before
  inventory-md v0.16.0), where tingbok's ``quantity`` is one pack's size;
* ``price:EUR:2.45/6`` (until 2026-12-13) as a price with no date and no
  shop, and the pack count as its unit.

What this script makes of it:

* **name**: the parts of a parenthesised aside (split at ``,`` and ``;``)
  that are clearly an inventory note are dropped (moved from, bought, rusty,
  in transit, ...: see ``_NOTE``), and the aside with them if nothing else
  is left.  No pattern knows every note, so names that stay as they are but
  hold a hint of one (see ``_DOUBTFUL``) get listed as REVIEW.  ``--write-names FILE``
  writes all of these, with the proposed name and the one before it in the
  git history, for editing; ``--names FILE`` then uses the edited names.
* **quantity**: ``TOTAL/COUNT`` is an average over non-uniform items (six
  onions weighing 600 g together), so no pack size can be read from it, and
  on a barcoded product it is probably a mistake.  It goes back to the newest
  quantity without a ``/`` in the database's git history, and is removed if
  there is none.  Either way it is listed as SUSPICIOUS: check the inventory
  line.
* **price**: a price with neither a date nor a shop is removed.  Every price
  ``tingbok-push`` sends has both.

It never writes the database.  Without ``--output`` it only prints the
changes; with ``--output FILE`` it also writes the cleaned database to FILE.
Putting that file in place is left to the operator (stop the service first,
or its next write wins).

The git history is needed, so run it on a database inside its checkout, as a
user git accepts there; ``--no-history`` does without, and removes every
``TOTAL/COUNT`` quantity.

Usage:
    python3 scripts/clean_inventory_leak.py [DB] [--write-names NAMES.txt]
    python3 scripts/clean_inventory_leak.py [DB] [--names NAMES.txt] [--output CLEAN.json]

DB defaults to src/tingbok/data/ean-db.json.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_DB = Path(__file__).parents[1] / "src" / "tingbok" / "data" / "ean-db.json"

_NOTE = re.compile(
    r"moved (?:from|to)\b|\bbought\b|\bkjøpt\b|\badded \d{4}-|\bwas \d{4}-|\brusty\b|corrod|^spare$|by mistake"
    r"|in transit|\border \d|\bexpired\b|utløpt|discard|not billed|register error|left by guest|not identified"
    r"|\bopened\b|spread over|^remaining|rest spent|^\d+ of \d+|best-before|in box due|in original box"
    r"|now located|previously|^(?:part )?used$|\bused as\b",
    re.IGNORECASE,
)
# Hints of a note, too weak to drop anything for, or outside parentheses.
_DOUBTFUL = re.compile(
    r"\b20\d\d-\d\d|\bexpired\b|\bopened\b|\bOLD\b|\bbroken\b|\breplac(?:e|es|ing)\b|\bgift\b|\bguest\b|\btaken\b|\bbrought\b"
    r"|\b(?:starboard|port|side|storage)\)|\bpending\b|photograph|\bfoto|tingbok|\breceipt\b|\bbarcode\b|\bpurchased?\b"
    r"|\bpromo\b|discount|\bgratis\b|\bextra roll\b|\bto be (?:installed|tried)\b|\bfor the\b|\bunknown\b|\bunclear\b"
    r"|\d+ (?:packs|bags|tins|jars)\b",
    re.IGNORECASE,
)
_PAREN = re.compile(r"\s*\(([^()]*)\)")


def _without_notes(match: re.Match[str]) -> str:
    """A parenthesised aside with its note-like parts dropped; nothing if all of it is notes."""
    parts = re.split(r"\s*[;,]\s*", match.group(1))
    kept = [part for part in parts if not _NOTE.search(part)]
    if len(kept) == len(parts):
        return match.group(0)
    return f" ({', '.join(kept)})" if kept else ""


def strip_notes(name: str) -> str:
    """*name* without the inventory notes in its parenthesised asides."""
    stripped = _PAREN.sub(_without_notes, name)
    return " ".join(stripped.split()) or name


class HistoryError(Exception):
    """The database's git history cannot be read."""


@dataclass
class Earlier:
    """What an entry held before, oldest first."""

    quantity: str | None = None  # the newest one without a "/"
    names: list[str] = field(default_factory=list)

    def name_before(self, current: str) -> str | None:
        """The newest name that is not the *current* one."""
        return next((n for n in reversed(self.names) if n != current), None)


def _git(*args: str) -> str:
    # git sets GIT_DIR and others for its hooks; they would override -C
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    run = subprocess.run(["git", *args], capture_output=True, text=True, env=env)
    if run.returncode != 0:
        raise HistoryError(run.stderr.strip() or f"git {args[2]} failed")
    return run.stdout


def read_history(db: Path) -> dict[str, Earlier]:
    """For each EAN, what *db*'s git history holds.  Reads only.

    Raises :class:`HistoryError` if *db* has no readable history.
    """
    db = db.resolve()
    root = Path(_git("-C", str(db.parent), "rev-parse", "--show-toplevel").strip()).resolve()
    rel = db.relative_to(root).as_posix()
    revs = _git("-C", str(root), "log", "--format=%H", "--", rel).split()
    if not revs:
        raise HistoryError(f"{db} is not tracked by git")
    found: dict[str, Earlier] = {}
    for rev in reversed(revs):
        try:
            version = json.loads(_git("-C", str(root), "show", f"{rev}:{rel}"))
        except (HistoryError, json.JSONDecodeError):
            continue  # the commit that removed the file, or a broken version
        for ean, entry in version.items():
            if not isinstance(entry, dict):
                continue
            earlier = found.setdefault(ean, Earlier())
            quantity, name = entry.get("quantity"), entry.get("name")
            if isinstance(quantity, str) and quantity and "/" not in quantity:
                earlier.quantity = quantity
            if isinstance(name, str) and name and earlier.names[-1:] != [name]:
                earlier.names.append(name)
    return found


def read_names(path: Path) -> dict[str, str]:
    """The edited names: ``EAN<TAB>NAME`` lines; blank and ``#`` lines are skipped."""
    names = {}
    for no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        ean, tab, name = line.partition("\t")
        if not tab or not name.strip():
            raise ValueError(f"{path}:{no}: not EAN<TAB>NAME: {line!r}")
        names[ean.strip()] = name.strip()
    return names


def clean_entry(
    entry: Any, earlier_quantity: str | None = None, chosen_name: str | None = None
) -> tuple[Any, list[tuple[str, Any, Any]]]:
    """A cleaned copy of *entry*, and the changes as ``(field, old, new)`` (``new`` ``None`` = removed).

    *earlier_quantity* is the entry's last quantity before the leak, if known;
    *chosen_name* a name picked by hand.  What is not a dict is left alone.
    """
    if not isinstance(entry, dict):
        return entry, []
    changes: list[tuple[str, Any, Any]] = []
    cleaned = copy.deepcopy(entry)
    name = entry.get("name")
    if isinstance(name, str) and (new_name := chosen_name or strip_notes(name)) != name:
        cleaned["name"] = new_name
        changes.append(("name", name, new_name))
    quantity = entry.get("quantity")
    if isinstance(quantity, str) and "/" in quantity:
        if earlier_quantity is None:
            del cleaned["quantity"]
        else:
            cleaned["quantity"] = earlier_quantity
        changes.append(("quantity", quantity, earlier_quantity))
    prices = entry.get("prices") or []
    leaked = [p for p in prices if isinstance(p, dict) and not (p.get("date") or p.get("shop"))]
    if leaked:
        cleaned["prices"] = [p for p in prices if p not in leaked]
        changes.extend(("price", p, None) for p in leaked)
    return (cleaned, changes) if changes else (entry, [])


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("db", nargs="?", type=Path, default=DEFAULT_DB, help="ean-db.json to read")
    ap.add_argument("--output", type=Path, help="write the cleaned database here (never the input)")
    ap.add_argument("--no-history", action="store_true", help="do without git; removes every TOTAL/COUNT quantity")
    names_group = ap.add_mutually_exclusive_group()
    names_group.add_argument("--write-names", type=Path, metavar="FILE", help="write the names to review here")
    names_group.add_argument("--names", type=Path, metavar="FILE", help="use the names in this edited file")
    args = ap.parse_args(argv)

    for written in (args.output, args.write_names):
        if written is not None and written.resolve() == args.db.resolve():
            print("the input is never written: give another file", file=sys.stderr)
            return 2

    db = json.loads(args.db.read_text(encoding="utf-8"))
    try:
        history = {} if args.no_history else read_history(args.db)
        chosen = read_names(args.names) if args.names else {}
    except HistoryError as e:
        print(f"cannot read the git history (--no-history does without): {e}", file=sys.stderr)
        return 2
    except ValueError as e:
        print(e, file=sys.stderr)
        return 2
    if unknown := sorted(set(chosen) - set(db)):
        print(f"not in the database: {', '.join(unknown)}", file=sys.stderr)
        return 2

    result: dict[str, Any] = {}
    changed = 0
    review: list[str] = []
    for ean, entry in db.items():
        earlier = history.get(ean, Earlier())
        cleaned, changes = clean_entry(entry, earlier.quantity, chosen.get(ean))
        result[ean] = cleaned
        changed += bool(changes)
        for what, old, new in changes:
            if what == "price":
                print(f"{ean}  price removed: {json.dumps(old, ensure_ascii=False)}")
            else:
                flag = "  SUSPICIOUS: averaged inventory amount" if what == "quantity" else ""
                print(f"{ean}  {what}: {old!r} -> {'(removed)' if new is None else repr(new)}{flag}")
        name = entry.get("name") if isinstance(entry, dict) else None
        if not isinstance(name, str) or ean in chosen:
            continue
        renamed = cleaned["name"] != name
        if renamed or _DOUBTFUL.search(name):
            if not renamed:
                print(f"{ean}  REVIEW name: {name!r}")
            before = earlier.name_before(name)
            review.append(
                f"# now:    {name}\n" + (f"# before: {before}\n" if before else "") + f"{ean}\t{cleaned['name']}\n"
            )
    print(f"\n{changed} entries would change, of {len(db)}; {len(review)} names to review")

    if args.write_names is not None:
        args.write_names.write_text(
            '# Edit the name after each number; "before" is the name it had earlier.\n'
            f"# Then run with: --names {args.write_names}\n\n" + "\n".join(review),
            encoding="utf-8",
        )
        print(f"names to review written to {args.write_names}")
    if args.output is not None:
        args.output.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        print(f"cleaned copy written to {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
