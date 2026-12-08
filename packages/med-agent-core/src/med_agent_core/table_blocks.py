"""Pure-stdlib structured table block normalization and citation-contract helpers."""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Tuple

from . import temporal

_INLINE_CITATION_RE = re.compile(r"\[(\d+)\]")


def citation_indices(citations: List[int], answer: Optional[str] = None) -> List[int]:
    """Union structured citations with inline ``[N]`` markers, preserving first-seen order."""
    out: List[int] = []
    seen: set[int] = set()
    for raw in citations or []:
        try:
            idx = int(raw)
        except (TypeError, ValueError):
            continue
        if idx not in seen:
            out.append(idx)
            seen.add(idx)
    if answer:
        for match in _INLINE_CITATION_RE.finditer(answer):
            idx = int(match.group(1))
            if idx not in seen:
                out.append(idx)
                seen.add(idx)
    return out



def block_temporal_text_and_refs(
    blocks: List[Any], *, include_refs: bool = False
) -> Tuple[str, List[int]]:
    """Render structured rows as lines so dates stay bound to their row values."""
    texts: List[str] = []
    refs: List[int] = []

    def collect_strings(value: Any) -> List[str]:
        found: List[str] = []
        if isinstance(value, dict):
            local_refs: List[int] = []
            for key, child in value.items():
                if key == "refs" and isinstance(child, list):
                    local_refs = [i for i in child if isinstance(i, int)]
                    refs.extend(local_refs)
                else:
                    found.extend(collect_strings(child))
            if include_refs and local_refs:
                markers = "".join(f"[{i}]" for i in local_refs)
                if found:
                    found[-1] = f"{found[-1]} {markers}".strip()
                else:
                    found.append(markers)
        elif isinstance(value, list):
            for child in value:
                found.extend(collect_strings(child))
        elif isinstance(value, str):
            found.append(value)
        return found

    def walk(value: Any) -> None:
        if isinstance(value, dict):
            rows = value.get("rows")
            if isinstance(rows, list):
                for row in rows:
                    cells = row.get("cells") if isinstance(row, dict) else None
                    row_text = collect_strings(
                        cells if isinstance(cells, dict) else row
                    )
                    if row_text:
                        texts.append(" | ".join(row_text))
                for key, child in value.items():
                    if key not in {"rows", "refs"}:
                        walk(child)
                if isinstance(value.get("refs"), list):
                    block_refs = [i for i in value["refs"] if isinstance(i, int)]
                    refs.extend(block_refs)
                    if include_refs and block_refs:
                        texts.append("".join(f"[{i}]" for i in block_refs))
                return
            texts.extend(collect_strings(value))
        elif isinstance(value, list):
            for child in value:
                walk(child)
        elif isinstance(value, str):
            texts.append(value)

    walk(blocks or [])
    return "\n".join(texts), sorted(set(refs))


def normalize_product_blocks(
    blocks: List[Any],
) -> Tuple[List[Any], List[Dict[str, Any]]]:
    """Validate table rows against their declared columns and repair one safe flat form.

    JSON Schema cannot express that the keys in every ``row.cells`` object must equal the dynamic
    ``columns[*].key`` values. Small models can therefore satisfy the grammar while emitting one
    cell per row under a placeholder key. When all cells form complete, citation-consistent groups
    in declared column order, rebuild those rows deterministically. Otherwise withhold the malformed
    block and surface a blocking product-contract issue.
    """

    def valid_cell(value: Any) -> bool:
        return (
            isinstance(value, dict)
            and set(value) == {"text", "refs"}
            and isinstance(value.get("text"), str)
            and isinstance(value.get("refs"), list)
            and all(isinstance(ref, int) for ref in value["refs"])
        )

    _EMPTY_CELL_PLACEHOLDERS = frozenset(
        {"", "-", "—", "–", "n/a", "na", "none", "active", "ongoing", "current", "unknown"}
    )

    def cell_matches_column(
        column: Any, cell: Dict[str, Any], *, allow_placeholder: bool = False
    ) -> bool:
        # Only date/weight columns have a regex-verifiable text shape — most real columns
        # (Medication, Dose, Route, Frequency, ...) are free text with no such format. For those,
        # this check has no opinion and defers entirely to the citation-consistency check below
        # (every cell in a repaired group shares the same non-empty refs): that is what actually
        # proves the flat cells were grouped correctly, independent of column semantics. Treating
        # "no verifiable format" as a hard failure — the previous behavior — meant every non-date/
        # weight table was silently dropped, regardless of whether the repair was correct.
        if not isinstance(column, dict):
            return False
        descriptor = " ".join(
            str(column.get(field) or "").casefold() for field in ("key", "label")
        )
        text = str(cell.get("text") or "").strip()
        if allow_placeholder and text.casefold() in _EMPTY_CELL_PLACEHOLDERS:
            return True
        if re.search(r"\bdate\b", descriptor):
            return re.fullmatch(r"\d{4}-\d{2}-\d{2}", text) is not None
        if re.search(r"\bweight\b", descriptor):
            return (
                re.fullmatch(
                    r"-?\d+(?:\.\d+)?\s*(?:kg|kgs?|kilograms?|lb|lbs?|pounds?)",
                    text,
                    flags=re.IGNORECASE,
                )
                is not None
            )
        return True

    normalized: List[Any] = []
    issues: List[Dict[str, Any]] = []
    for position, block in enumerate(blocks or []):
        columns = block.get("columns") if isinstance(block, dict) else None
        rows = block.get("rows") if isinstance(block, dict) else None
        keys = [
            str(column.get("key") or "").strip()
            for column in (columns or [])
            if isinstance(column, dict)
        ]
        base_valid = (
            isinstance(block, dict)
            and block.get("kind") == "table"
            and isinstance(block.get("title"), str)
            and isinstance(columns, list)
            and len(keys) == len(columns)
            and bool(keys)
            and all(keys)
            and len(set(keys)) == len(keys)
            and isinstance(rows, list)
            and bool(rows)
        )
        row_cells = [
            row.get("cells") if isinstance(row, dict) else None for row in (rows or [])
        ]

        def canonical_row_cells(cells: Any) -> Optional[Dict[str, Any]]:
            if (
                not isinstance(cells, dict)
                or not cells
                or len(cells) > len(keys)
                or not all(valid_cell(cell) for cell in cells.values())
            ):
                return None
            if set(cells) == set(keys):
                return cells
            remapped: Dict[str, Any] = {}
            used_cols: set[str] = set()
            for ck, cell in cells.items():
                ck_str = str(ck or "").strip()
                if not ck_str:
                    return None
                exact_cols = [
                    (col, col_key)
                    for col, col_key in zip(columns or [], keys)
                    if col_key not in used_cols
                    and ck_str in {col_key, str((col or {}).get("label") or "").strip()}
                ]
                if len(exact_cols) == 1:
                    chosen_col, chosen_key = exact_cols[0]
                else:
                    folded = ck_str.casefold()
                    ci_cols = [
                        (col, col_key)
                        for col, col_key in zip(columns or [], keys)
                        if col_key not in used_cols
                        and folded
                        in {
                            t.casefold()
                            for t in (col_key, str((col or {}).get("label") or "").strip())
                            if t
                        }
                    ]
                    if len(ci_cols) != 1:
                        return None
                    chosen_col, chosen_key = ci_cols[0]
                if ck != chosen_key and not cell_matches_column(
                    chosen_col, cell, allow_placeholder=True
                ):
                    return None
                used_cols.add(chosen_key)
                remapped[chosen_key] = cell
            for col_key in keys:
                if col_key not in remapped:
                    remapped[col_key] = {"text": "", "refs": []}
            return remapped

        canonical_cells = (
            [canonical_row_cells(cells) for cells in row_cells] if base_valid else []
        )
        if base_valid and all(c is not None for c in canonical_cells):
            non_empty_cols = [
                (col, col_key)
                for col, col_key in zip(columns or [], keys)
                if any(
                    str((c or {}).get(col_key, {}).get("text") or "").strip()
                    for c in canonical_cells
                )
            ]
            if not non_empty_cols:
                issues.append(
                    {
                        "id": "table_contract",
                        "status": "fail",
                        "severity": "block",
                        "reason": (
                            f"Structured table {position + 1} was withheld because every column was empty."
                        ),
                        "source_indices": block_temporal_text_and_refs([block])[1],
                    }
                )
                continue
            kept_keys = [col_key for _col, col_key in non_empty_cols]
            pruned_cells = [
                {col_key: c[col_key] for col_key in kept_keys}
                for c in canonical_cells
                if c is not None
            ]
            if len(kept_keys) == len(keys) and all(
                c == orig for c, orig in zip(pruned_cells, row_cells)
            ):
                normalized.append(block)
            else:
                repaired = dict(block)
                repaired["columns"] = [col for col, _col_key in non_empty_cols]
                repaired["rows"] = [{"cells": c} for c in pruned_cells]
                normalized.append(repaired)
            continue

        repairable = (
            base_valid
            and len(row_cells) % len(keys) == 0
            and all(
                isinstance(cells, dict)
                and len(cells) == 1
                and all(valid_cell(cell) for cell in cells.values())
                for cells in row_cells
            )
        )
        repaired_rows: List[Dict[str, Any]] = []
        if repairable:
            flat_cells = [next(iter(cells.values())) for cells in row_cells]
            for start in range(0, len(flat_cells), len(keys)):
                group = flat_cells[start : start + len(keys)]
                ref_sets = {tuple(cell["refs"]) for cell in group}
                if (
                    len(ref_sets) != 1
                    or not next(iter(ref_sets), ())
                    or not all(
                        cell_matches_column(column, cell)
                        for column, cell in zip(columns, group)
                    )
                ):
                    repairable = False
                    break
                repaired_rows.append(
                    {"cells": {key: cell for key, cell in zip(keys, group)}}
                )
        if repairable:
            repaired = dict(block)
            repaired["rows"] = repaired_rows
            normalized.append(repaired)
            continue

        issues.append(
            {
                "id": "table_contract",
                "status": "fail",
                "severity": "block",
                "reason": (
                    f"Structured table {position + 1} was withheld because its row cells did not "
                    "match the declared column keys and could not be repaired safely."
                ),
                "source_indices": block_temporal_text_and_refs([block])[1]
                if isinstance(block, dict)
                else [],
            }
        )
    return normalized, issues


def enforce_product_citation_contract(
    answer: str, citations: List[int], blocks: List[Any]
) -> Tuple[str, List[int], List[Dict[str, Any]]]:
    """Canonicalize explicit citation usage for product envelopes without mutating prose.

    Grouped bracket lists (e.g. ``[19, 17]``) are expanded into separate ``[19][17]`` tokens so
    inline link renderers match every cited record. Explicit inline markers and table-cell refs take
    precedence when present; otherwise declared top-level ``citations`` remain attached cleanly so
    downstream reference resolution and grounding still cover every declared source without
    editing prose or blocking on unscoped arrays.
    """
    answer, _grouped_indices = temporal.canonicalize_citations(answer)
    declared = citation_indices(citations)
    inline = citation_indices([], answer)
    block_refs = block_temporal_text_and_refs(blocks or [])[1]
    explicit = citation_indices(inline + block_refs)
    if explicit:
        return answer, explicit, []
    return answer, declared, []


_citation_indices = citation_indices
_block_temporal_text_and_refs = block_temporal_text_and_refs
_normalize_product_blocks = normalize_product_blocks
_enforce_product_citation_contract = enforce_product_citation_contract
