"""Minimal Fabric-compatible .ipynb writer (no dependencies)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable, List


def _code_cell(source: str) -> dict:
    return {
        "cell_type": "code",
        "metadata": {},
        "execution_count": None,
        "outputs": [],
        "source": source.splitlines(keepends=True),
    }


def _md_cell(source: str) -> dict:
    return {
        "cell_type": "markdown",
        "metadata": {},
        "source": source.splitlines(keepends=True),
    }


def write_notebook(path: Path, cells: Iterable[dict]) -> Path:
    """Write a list of cells to a Fabric-compatible ipynb file."""
    nb = {
        "cells": list(cells),
        "metadata": {
            "kernelspec": {"name": "python3", "display_name": "Python 3"},
            "language_info": {"name": "python"},
            "microsoft": {
                "ms_spell_check": {"ms_spell_check_language": "en"},
                "host": {"Fabric": {"language": "python"}},
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(nb, indent=1))
    return path


def build_cells(md: str, *code_blocks: str) -> List[dict]:
    cells: List[dict] = [_md_cell(md)]
    for c in code_blocks:
        cells.append(_code_cell(c))
    return cells
