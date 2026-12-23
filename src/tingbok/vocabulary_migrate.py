"""Reconcile a data-dir ``vocabulary.yaml`` against the packaged one.

A deployment whose ``TINGBOK_DATA_DIR`` lies outside the checkout is seeded
with the packaged vocabulary once, and then takes runtime writes
(``PUT /api/vocabulary/{id}``) of its own.  Fixes to the packaged vocabulary
reach it only through this module.

It is a three-way merge per concept.  The base is the packaged file as the
data dir last saw it, kept next to the data file (:func:`base_path_for`):

* a concept the packaged copy has not changed since the base keeps whatever
  the data dir has;
* a concept the data dir has not changed since the base follows the packaged
  copy, which adds, replaces and removes it alike;
* a concept both changed keeps the data dir's version and is reported as a
  conflict, since overwriting it would lose a runtime write.  The base keeps
  its old entry for it, so the warning repeats at every startup until the
  data dir's version matches the packaged one (or the base is edited by hand).

A data dir seeded before this existed has no base.  A difference could then be
a packaged fix or a runtime write and nothing tells which, so only concepts the
data dir lacks altogether are added; the base is recorded for the next time.
Every concept that differed then counts as a local edit from there on: it
never follows the package again, and each later packaged change to it is a
conflict.  To re-sync one, delete it from both the data file and the base:
the next startup adds it back from the packaged copy.

The data file is edited as text, concept by concept, so its comments and
formatting stay as they were: a comment above a concept stays above it.  A
concept taken from the packaged copy is copied with the packaged file's own
formatting, without the comments around it.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from tingbok.fileutil import write_atomically

logger = logging.getLogger(__name__)

_MISSING = object()


@dataclass
class ReconcileResult:
    """What :func:`reconcile_vocabulary` did, by concept id."""

    added: list[str] = field(default_factory=list)
    updated: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    #: Changed on both sides; the data dir's version was kept.
    conflicts: list[str] = field(default_factory=list)
    #: Whether the base file was (re)written.
    base_written: bool = False

    @property
    def changed(self) -> bool:
        """Whether the data file was rewritten."""
        return bool(self.added or self.updated or self.removed)


def base_path_for(data_path: Path) -> Path:
    """Where the packaged copy last merged into *data_path* is kept."""
    return data_path.with_name(f".{data_path.stem}.packaged{data_path.suffix}")


def _plain_concepts(text: str) -> dict[str, Any]:
    doc = yaml.safe_load(text) or {}
    return doc.get("concepts") or {}


def reconcile_vocabulary(packaged_path: Path, data_path: Path) -> ReconcileResult:
    """Merge changes to *packaged_path* into *data_path*, in place.

    Compares concepts as data, so formatting and comments do not count as a
    change; the data file is rewritten only when a concept actually changed.
    Afterwards the base is the current packaged file, except for the entries
    of conflicting concepts; it is written only when that differs from what
    is there.  A *data_path* that is *packaged_path* is left alone, with no
    base written.
    """
    result = ReconcileResult()
    if data_path.resolve() == packaged_path.resolve():
        return result

    base_path = base_path_for(data_path)
    packaged_text = packaged_path.read_text(encoding="utf-8")
    data_text = data_path.read_text(encoding="utf-8")
    old_base_text = base_path.read_text(encoding="utf-8") if base_path.exists() else None
    packaged = _plain_concepts(packaged_text)
    data = _plain_concepts(data_text)
    base = _plain_concepts(old_base_text) if old_base_text is not None else None

    take: list[str] = []  # ids whose packaged version (or absence) wins
    if base is None:
        take = [cid for cid in packaged if cid not in data]
    else:
        for cid in dict.fromkeys([*packaged, *base]):
            p = packaged.get(cid, _MISSING)
            b = base.get(cid, _MISSING)
            d = data.get(cid, _MISSING)
            if p == b or d == p:
                continue
            if d == b:
                take.append(cid)
            else:
                result.conflicts.append(cid)

    if take:
        new_data_text = _apply(packaged_text, data_text, take, packaged, data, result)
        write_atomically(data_path, new_data_text)
    for cid in result.conflicts:
        logger.warning(
            "vocabulary.yaml: '%s' changed both in the packaged vocabulary and in %s; kept the latter",
            cid,
            data_path,
        )

    base_text = packaged_text
    if result.conflicts:
        assert base is not None  # conflicts need a base
        new_base = dict(packaged)
        for cid in result.conflicts:
            if cid in base:
                new_base[cid] = base[cid]
            else:
                new_base.pop(cid, None)
        base_text = (
            "# The packaged vocabulary.yaml as last merged into vocabulary.yaml, except\n"
            "# for concepts edited on both sides (see tingbok.vocabulary_migrate).\n"
            + yaml.safe_dump({"concepts": new_base}, sort_keys=False, allow_unicode=True)
        )
    if base_text != old_base_text:
        write_atomically(base_path, base_text)
        result.base_written = True
    return result


def _concept_spans(text: str) -> tuple[int, int, dict[str, tuple[int, int]]]:
    """Locate the concepts of a vocabulary file in its lines.

    Returns the line index right after ``concepts:``, the column of the
    concept keys, and per concept id the half-open line range of its body:
    its key line up to its last line that is neither blank nor a comment at
    the keys' own indentation.  Those are left to the gap before the next
    concept, which is where a comment about that next concept sits; a deeper
    indented comment after the last value still belongs to the body.
    """
    lines = text.splitlines(keepends=True)
    root = yaml.compose(text, Loader=yaml.SafeLoader)
    if not isinstance(root, yaml.MappingNode):
        raise ValueError("vocabulary file is not a mapping")
    top = root.value
    idx = next(i for i, (k, _) in enumerate(top) if k.value == "concepts")
    concepts_key, concepts_node = top[idx]
    limit = top[idx + 1][0].start_mark.line if idx + 1 < len(top) else len(lines)
    if not isinstance(concepts_node, yaml.MappingNode) or concepts_node.flow_style:
        raise ValueError("concepts is not a block mapping")
    keys = [(k.value, k.start_mark.line, k.start_mark.column) for k, _ in concepts_node.value]
    column = keys[0][2] if keys else 2

    def outside(ln: str) -> bool:
        """A blank line, or a comment no deeper than the keys: not part of a body."""
        stripped = ln.lstrip()
        return not stripped or (stripped.startswith("#") and len(ln) - len(stripped) <= column)

    spans: dict[str, tuple[int, int]] = {}
    for n, (cid, line, _col) in enumerate(keys):
        end = keys[n + 1][1] if n + 1 < len(keys) else limit
        while end > line + 1 and outside(lines[end - 1]):
            end -= 1
        spans[cid] = (line, end)
    return concepts_key.start_mark.line + 1, column, spans


def _apply(
    packaged_text: str,
    data_text: str,
    take: list[str],
    packaged: dict[str, Any],
    data: dict[str, Any],
    result: ReconcileResult,
) -> str:
    """Return *data_text* with the packaged version of every id in *take*."""
    expected = dict(data)
    for cid in take:
        if cid in packaged:
            expected[cid] = packaged[cid]
        else:
            expected.pop(cid, None)

    if not data:
        # Nothing to keep the place of: write the concepts out afresh.
        doc = yaml.safe_load(data_text) or {}
        doc["concepts"] = expected
        result.added.extend(cid for cid in take if cid in packaged)
        return yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)

    pkg_lines = packaged_text.splitlines(keepends=True)
    _, pkg_col, pkg_spans = _concept_spans(packaged_text)
    lines = data_text.splitlines(keepends=True)
    after_key, col, spans = _concept_spans(data_text)
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"

    def packaged_body(cid: str) -> list[str]:
        start, end = pkg_spans[cid]
        body = pkg_lines[start:end]
        if body and not body[-1].endswith("\n"):
            body[-1] += "\n"
        shift = col - pkg_col
        if shift > 0:
            return [" " * shift + ln if ln.strip() else ln for ln in body]
        if shift < 0:
            if any(ln.strip() and not ln.startswith(" " * -shift) for ln in body):
                raise ValueError(f"cannot re-indent packaged concept {cid!r}")
            return [ln[-shift:] if ln.strip() else ln for ln in body]
        return body

    replaced: dict[str, list[str] | None] = {}  # None: removed
    after: dict[str | None, list[str]] = {}  # new concepts, by the concept they follow
    present = set(data)
    pkg_order = list(packaged)
    for cid in take:
        if cid not in packaged:
            replaced[cid] = None
            result.removed.append(cid)
        elif cid in data:
            replaced[cid] = packaged_body(cid)
            result.updated.append(cid)
    for cid in sorted((c for c in take if c in packaged and c not in data), key=pkg_order.index):
        # After the nearest preceding packaged concept the data dir has, so a
        # new concept sits with its siblings rather than at the end.
        anchor = next((p for p in reversed(pkg_order[: pkg_order.index(cid)]) if p in present), None)
        after.setdefault(anchor, []).append(cid)
        present.add(cid)
        result.added.append(cid)

    def emit_new(anchor: str | None, out: list[str]) -> None:
        for cid in after.get(anchor, []):
            out.extend(packaged_body(cid))
            emit_new(cid, out)

    ordered = sorted(spans.items(), key=lambda item: item[1][0])
    out = lines[:after_key]
    emit_new(None, out)
    out.extend(lines[after_key : ordered[0][1][0]])
    for n, (cid, (start, end)) in enumerate(ordered):
        gap_end = ordered[n + 1][1][0] if n + 1 < len(ordered) else len(lines)
        body = replaced.get(cid, lines[start:end])
        if body is not None:
            out.extend(body)
        emit_new(cid, out)
        out.extend(lines[end:gap_end])

    new_text = "".join(out)
    if _plain_concepts(new_text) != expected:
        raise ValueError("merging the packaged vocabulary did not give the expected concepts")
    return new_text
