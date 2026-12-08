"""File-backed clinical system prompt loader."""

from __future__ import annotations

from pathlib import Path
from typing import Optional

_DEFAULT_PROMPTS_DIR: Optional[Path] = None


def prompt_names(prompts_dir: Optional[Path] = None) -> list[str]:
    """Return available prompt stems under `prompts_dir`."""
    target_dir = prompts_dir or _DEFAULT_PROMPTS_DIR
    if target_dir is None:
        return []
    try:
        return sorted(p.stem for p in Path(target_dir).glob("*.txt") if p.is_file())
    except FileNotFoundError:
        return []


def load_prompt(name: str, *, prompts_dir: Optional[Path] = None) -> str:
    """Return prompt `name` text with trailing newline stripped."""
    target_dir = prompts_dir or _DEFAULT_PROMPTS_DIR
    if target_dir is None:
        raise FileNotFoundError(f"No prompts directory configured when loading prompt {name!r}.")
    path = Path(target_dir) / f"{name}.txt"
    try:
        return path.read_text(encoding="utf-8").rstrip("\n")
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"prompt {name!r} not found at {path} — every configured execution mode "
            f"must reference an existing file under {target_dir}"
        ) from exc
