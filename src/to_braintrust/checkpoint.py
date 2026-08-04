from __future__ import annotations

import json
from pathlib import Path
from typing import Any


class Checkpoint:
    def __init__(self, path: Path, *, resume: bool = True) -> None:
        self.path = path
        self.data: dict[str, Any] = {
            "completed": [],
            "targets": {},
            "cursors": {},
            "offsets": {},
            "page_sizes": {},
            "extractions": {},
            "values": {},
        }
        if resume and path.exists():
            self.data = json.loads(path.read_text())
            self.data.setdefault("cursors", {})
            self.data.setdefault("offsets", {})
            self.data.setdefault("page_sizes", {})
            self.data.setdefault("extractions", {})
            self.data.setdefault("values", {})

    def completed(self, key: str) -> bool:
        return key in self.data["completed"]

    def mark_completed(self, key: str) -> None:
        if key not in self.data["completed"]:
            self.data["completed"].append(key)
        self.save()

    def target(self, kind: str, source_id: str) -> str | None:
        return self.data["targets"].get(kind, {}).get(source_id)

    def set_target(self, kind: str, source_id: str, target_id: str) -> None:
        self.data["targets"].setdefault(kind, {})[source_id] = target_id
        self.save()

    def cursor(self, key: str) -> str | None:
        value = self.data["cursors"].get(key)
        return str(value) if value is not None else None

    def set_cursor(self, key: str, next_cursor: str | None) -> None:
        self.data["cursors"][key] = next_cursor
        self.data["offsets"][key] = 0
        self.save()

    def offset(self, key: str) -> int:
        return int(self.data["offsets"].get(key, 0))

    def set_position(self, key: str, next_cursor: str, next_offset: int) -> None:
        self.data["cursors"][key] = next_cursor
        self.data["offsets"][key] = next_offset
        self.save()

    def bind_page_size(self, key: str, page_size: int) -> None:
        existing = self.data["page_sizes"].get(key)
        if existing is not None and existing != page_size and self.cursor(key) is not None:
            raise RuntimeError(
                f"Cannot resume {key!r} with page size {page_size}; "
                f"its checkpoint uses {existing}. Restore the original "
                "TO_BRAINTRUST_PAGE_SIZE or start with a fresh state directory."
            )
        self.data["page_sizes"][key] = page_size
        self.save()

    def bind_extraction(self, key: str, fingerprint: str) -> None:
        existing = self.data["extractions"].get(key)
        if existing is None and self.cursor(key) is not None:
            # Checkpoints written before extraction fingerprints existed always
            # used the API transport.
            existing = "api:v1"
        if existing is not None and existing != fingerprint and self.cursor(key) is not None:
            raise RuntimeError(
                f"Cannot resume {key!r} with extraction {fingerprint!r}; "
                f"its checkpoint uses {existing!r}. Restore the original "
                "--extract mode or start with a fresh state directory."
            )
        self.data["extractions"][key] = fingerprint
        self.save()

    def value(self, key: str) -> Any:
        return self.data["values"].get(key)

    def set_value(self, key: str, value: Any) -> None:
        self.data["values"][key] = value
        self.save()

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.data, indent=2, sort_keys=True) + "\n")
        temporary.replace(self.path)
