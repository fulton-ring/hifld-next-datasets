"""Explicit version-scoped corrections to a prepared discovery catalog only."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict, dataclass
from pathlib import Path, PurePosixPath

from .catalog import _write_docs
from .nfhl_identity import validate_nfhl_flood_zone_identity


@dataclass(frozen=True)
class CatalogMetadataCorrection:
    version_path: str
    reason: str
    title: str | None = None
    description: str | None = None

    def __post_init__(self) -> None:
        path = PurePosixPath(self.version_path)
        if (
            len(path.parts) != 4
            or path.is_absolute()
            or ".." in path.parts
            or path.as_posix() != self.version_path
            or "\\" in self.version_path
        ):
            raise ValueError("Metadata correction requires a full version path")
        if not self.reason.strip():
            raise ValueError("Metadata correction requires its evidence/reason")
        if self.title is not None and not self.title.strip():
            raise ValueError("Corrected title cannot be empty")

    def to_dict(self) -> dict:
        return asdict(self)


def apply_catalog_metadata_corrections(
    root: Path, corrections: tuple[CatalogMetadataCorrection, ...]
) -> None:
    """Correct display titles/descriptions, preserving all schema and assets."""
    if len({item.version_path for item in corrections}) != len(corrections):
        raise ValueError("Only one metadata correction per version is permitted")
    documents: dict[Path, dict] = {}
    docs: list[tuple[Path, str, str]] = []
    with sqlite3.connect(root / "_catalog/catalog.sqlite") as connection:
        for correction in corrections:
            version = correction.version_path
            row = connection.execute(
                "SELECT file_path,is_latest FROM versions WHERE version_path = ?",
                (version,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Metadata correction version is absent: {version}")
            path = root / version / "collection.json"
            document = json.loads(path.read_text())
            if document.get("id") != version:
                raise ValueError(
                    "Metadata correction STAC identity differs from SQLite"
                )
            for name in ("title", "description"):
                value = getattr(correction, name)
                if value is not None:
                    document[name] = value
            document.setdefault("hifld:metadata_corrections", []).append(
                {
                    **correction.to_dict(),
                    "scope": "Discovery metadata only; original source documents and data assets are unchanged.",
                }
            )
            documents[path] = document
            docs.append(
                (
                    path.parent,
                    document["title"],
                    document["description"]
                    + "\n\nMetadata correction: "
                    + correction.reason,
                )
            )
            if row[1] and (
                correction.title is not None or correction.description is not None
            ):
                file_path = row[0]
                file_document_path = root / file_path / "catalog.json"
                file_document = json.loads(file_document_path.read_text())
                for name in ("title", "description"):
                    value = getattr(correction, name)
                    if value is not None:
                        file_document[name] = value
                documents[file_document_path] = file_document
                docs.append(
                    (
                        file_document_path.parent,
                        file_document["title"],
                        file_document["description"],
                    )
                )
                connection.execute(
                    "UPDATE files SET title = COALESCE(?,title),description = COALESCE(?,description) WHERE file_path = ?",
                    (correction.title, correction.description, file_path),
                )
                connection.execute(
                    "UPDATE file_fts SET title = COALESCE(?,title),description = COALESCE(?,description) WHERE file_path = ?",
                    (correction.title, correction.description, file_path),
                )
            if correction.title is not None:
                # Child-link titles are display metadata in both parent levels.
                parents = [
                    (path.parent.parent / "catalog.json", version + "/collection.json")
                ]
                if row[1]:
                    parents.append(
                        (
                            path.parent.parent.parent / "catalog.json",
                            row[0] + "/catalog.json",
                        )
                    )
                for parent, target in parents:
                    parent_document = documents.get(parent) or json.loads(
                        parent.read_text()
                    )
                    for link in parent_document.get("links", []):
                        if link.get("rel") == "child" and (
                            link.get("href", "").endswith("/" + target)
                            or link.get("href")
                            in {
                                path.parent.name + "/collection.json",
                                path.parent.parent.name + "/catalog.json",
                            }
                        ):
                            link["title"] = correction.title
                    documents[parent] = parent_document
        for path in root.rglob("collection.json"):
            document = documents.get(path) or json.loads(path.read_text())
            validate_nfhl_flood_zone_identity(
                document["id"],
                document["title"],
                document.get("hifld:geometry_type"),
                (column["name"] for column in document.get("table:columns", [])),
            )
    for path, document in documents.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document, sort_keys=True, indent=2) + "\n")
    for directory, title, description in docs:
        _write_docs(directory, title, description)
