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
    column_renames: tuple[tuple[str, str], ...] = ()
    column_descriptions: tuple[tuple[str, str], ...] = ()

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
    """Update SQLite and discovery documents without changing source/data assets.

    This runs before the existing bundle validation and exact-byte inventory.
    Original source dictionaries remain original documents, not a claim that
    their historical field names are callable physical GeoParquet columns.
    """
    if len({item.version_path for item in corrections}) != len(corrections):
        raise ValueError("Only one metadata correction per version is permitted")
    documents: dict[Path, dict] = {}
    docs: list[tuple[Path, str, str]] = []
    with sqlite3.connect(root / "_catalog/catalog.sqlite") as connection:
        for correction in corrections:
            version = correction.version_path
            row = connection.execute(
                "SELECT file_path,is_latest,feature_id_column FROM versions WHERE version_path = ?",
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
            table_columns = document.get("table:columns")
            if not isinstance(table_columns, list):
                raise TypeError("Metadata correction requires STAC table columns")
            stac_names = [column["name"] for column in table_columns]
            sqlite_names = [
                column[0]
                for column in connection.execute(
                    "SELECT name FROM columns WHERE version_path = ? ORDER BY ordinal",
                    (version,),
                )
            ]
            if stac_names != sqlite_names:
                raise ValueError("Existing STAC and SQLite columns disagree")
            for old, new in correction.column_renames:
                if old not in stac_names or new in stac_names or not new.strip():
                    raise ValueError(
                        "Metadata column rename source absent or target collides"
                    )
                connection.execute(
                    "UPDATE columns SET name = ? WHERE version_path = ? AND name = ?",
                    (new, version, old),
                )
                for column in table_columns:
                    if column["name"] == old:
                        column["name"] = new
                stac_names[stac_names.index(old)] = new
                if row[2] == old:
                    connection.execute(
                        "UPDATE versions SET feature_id_column = ? WHERE version_path = ?",
                        (new, version),
                    )
                    document["hifld:feature_id_column"] = new
            for name, description in correction.column_descriptions:
                if name not in stac_names or not description.strip():
                    raise ValueError(
                        "Metadata column description requires an existing field"
                    )
                connection.execute(
                    "UPDATE columns SET description = ? WHERE version_path = ? AND name = ?",
                    (description, version, name),
                )
                for column in table_columns:
                    if column["name"] == name:
                        column["description"] = description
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
            output_dictionary_path = path.parent / "metadata/output_dictionary.json"
            output_dictionary = {
                "name": version,
                "title": document["title"],
                "description": document["description"],
                "columns": table_columns,
                "metadata_corrections": document["hifld:metadata_corrections"],
                "scope": "Authoritative discovery/output schema; source dictionaries remain unchanged.",
            }
            documents[output_dictionary_path] = output_dictionary
            self_href = next(
                (
                    link["href"]
                    for link in document.get("links", [])
                    if link.get("rel") == "self"
                ),
                "collection.json",
            )
            output_href = (
                self_href.rsplit("/", 1)[0] + "/metadata/output_dictionary.json"
                if "/" in self_href
                else "metadata/output_dictionary.json"
            )
            document.setdefault("links", []).append(
                {
                    "rel": "describedby",
                    "type": "application/json",
                    "href": output_href,
                    "title": "Corrected output dictionary (authoritative discovery schema)",
                }
            )
            for asset in document.get("assets", {}).values():
                if "data_dictionary.json" in asset.get("href", ""):
                    document["links"].append(
                        {
                            "rel": "via",
                            "type": "application/json",
                            "href": asset["href"],
                            "title": "Original source dictionary (historical field names)",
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
