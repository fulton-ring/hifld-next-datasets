"""Exact-byte metadata revisions inheriting, never reaccepting, data references."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sqlite3
import tempfile
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from urllib.parse import urljoin
from uuid import uuid4

from dagster_hifld.evidence_io import validate_evidence_directory, write_json_atomic
from dagster_hifld.release_approval import (
    ReleaseApprovalError,
    _registry,
    _storage_identity,
    verifier_implementation_sha256,
)
from dagster_hifld.resources import (
    PublishedStorageResource,
    _file_md5,
    _gcs_client,
    _native_gcs_snapshot,
)

from .metadata_corrections import (
    CatalogMetadataCorrection,
    apply_catalog_metadata_corrections,
)
from .release import ReleasePointer
from .validation import validate_candidate_tree
from .workflow import _plan_outside_storage, prepared_plan_approval

POINTER_KEY = "_catalog/current.json"
KIND = "discovery-metadata-revision-v1"
SCOPE = (
    "Inherits unchanged baseline asset references, including legacy or missing checksums; "
    "does not verify data bytes, source authority, rights, geometry, or modern data acceptance."
)
MAX_METADATA_BYTES = 256 * 1024 * 1024
MAX_METADATA_FILES = 20000


def _sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def _json(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _safe_path(value: str) -> str:
    path = PurePosixPath(value)
    if (
        not value
        or path.is_absolute()
        or path.as_posix() != value
        or ".." in path.parts
        or "\\" in value
    ):
        raise ValueError("Unsafe metadata inventory path")
    return value


def _inventory(root: Path) -> dict:
    validate_evidence_directory(root)
    return {
        p.relative_to(root).as_posix(): {
            "sha256": _sha(p.read_bytes()),
            "bytes": p.stat().st_size,
        }
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _catalog(root: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(root / "_catalog/catalog.sqlite")
    if (
        connection.execute("PRAGMA quick_check").fetchone() != ("ok",)
        or connection.execute("PRAGMA application_id").fetchone() != (1212761676,)
        or connection.execute("PRAGMA user_version").fetchone()[0] not in {1, 2}
    ):
        connection.close()
        raise ValueError("Unsupported or invalid baseline SQLite catalog")
    return connection


def _documents(root: Path) -> dict:
    return {
        p.relative_to(root).as_posix(): json.loads(p.read_text())
        for p in sorted(root.rglob("*.json"))
        if p.name in {"catalog.json", "collection.json"}
    }


def _validate_closure(
    root: Path, release_root: str, *, legacy_docs: bool = False
) -> None:
    documents = _documents(root)
    with _catalog(root) as connection:
        expected = {"catalog.json"}
        for table, field in [
            ("collections", "catalog_href"),
            ("datasets", "catalog_href"),
            ("files", "catalog_href"),
            ("versions", "collection_href"),
        ]:
            for (href,) in connection.execute(f"SELECT {field} FROM {table}"):
                expected.add(href.removeprefix(release_root + "/"))
    if expected != set(documents):
        raise ValueError("Discovery document closure differs from SQLite populations")
    for name, document in documents.items():
        self_url = release_root + "/" + name
        selves = [
            link.get("href")
            for link in document.get("links", [])
            if link.get("rel") == "self"
        ]
        if selves != [self_url]:
            raise ValueError("Discovery document self link differs from its release")
        for link in document.get("links", []):
            if link.get("rel") in {
                "self",
                "root",
                "parent",
                "child",
                "latest-version",
                "agents",
                "describedby",
            }:
                target = urljoin(self_url, link["href"])
                if target.startswith(release_root + "/"):
                    if not (
                        root / _safe_path(target.removeprefix(release_root + "/"))
                    ).is_file():
                        raise ValueError("Missing discovery document/link target")
                elif link.get("rel") in {
                    "self",
                    "root",
                    "parent",
                    "child",
                    "latest-version",
                    "agents",
                }:
                    canonical_root = release_root.split("/releases/", 1)[0] + "/"
                    inherited_doc = target.removeprefix(canonical_root)
                    if not (
                        legacy_docs
                        and link.get("rel") == "agents"
                        and target.startswith(canonical_root)
                        and PurePosixPath(inherited_doc).name == "AGENTS.md"
                        and (root / _safe_path(inherited_doc)).is_file()
                    ):
                        raise ValueError("Discovery navigation escapes its release")
    validate_candidate_tree(root)


def _inherited_projection(root: Path, release_root: str) -> dict:
    """Keep legacy descriptors as-is, rather than interpreting them as new assets."""
    with _catalog(root) as connection:
        tables = {}
        for table in [
            "collections",
            "datasets",
            "files",
            "versions",
            "formats",
            "assets",
            "asset_locations",
            "asset_objects",
            "quality",
            "tags",
        ]:
            rows = connection.execute(f"SELECT * FROM {table}").fetchall()
            tables[table] = sorted(
                [list(row) for row in rows], key=lambda row: _json(row)
            )
        file_columns = [
            row[1] for row in connection.execute("PRAGMA table_info(files)")
        ]
        for row in tables["files"]:
            row[file_columns.index("title")] = None
            row[file_columns.index("description")] = None
        tables["column_facts"] = connection.execute(
            "SELECT column_path,version_path,ordinal,data_type,nullable,is_geometry,null_count,unique_count,min_value,max_value,statistics_json FROM columns ORDER BY column_path"
        ).fetchall()
        for table, field in [
            ("collections", "catalog_href"),
            ("datasets", "catalog_href"),
            ("files", "catalog_href"),
            ("versions", "collection_href"),
        ]:
            index = [
                row[1] for row in connection.execute(f"PRAGMA table_info({table})")
            ].index(field)
            for row in tables[table]:
                row[index] = row[index].removeprefix(release_root + "/")
    stac = {}
    for name, document in _documents(root).items():
        protected = {
            key: value
            for key, value in document.items()
            if key
            not in {
                "links",
                "title",
                "description",
                "table:columns",
                "hifld:metadata_corrections",
            }
        }
        protected["column_facts"] = [
            {
                key: value
                for key, value in column.items()
                if key not in {"name", "description"}
            }
            for column in document.get("table:columns", [])
        ]
        stac[name] = protected
    return {"sqlite": tables, "stac": stac}


def _corrections(values: list[dict]) -> tuple[CatalogMetadataCorrection, ...]:
    return tuple(
        CatalogMetadataCorrection(
            **{
                **item,
                "column_renames": tuple(
                    tuple(pair) for pair in item.get("column_renames", [])
                ),
                "column_descriptions": tuple(
                    tuple(pair) for pair in item.get("column_descriptions", [])
                ),
            }
        )
        for item in values
    )


def _derive(
    baseline: Path,
    tree: Path,
    old_root: str,
    new_root: str,
    generation: str,
    corrections: tuple[CatalogMetadataCorrection, ...],
) -> None:
    shutil.copytree(baseline, tree)
    for name, document in _documents(tree).items():
        for link in document.get("links", []):
            href = link.get("href", "")
            if href.startswith(old_root + "/"):
                target = _safe_path(href.removeprefix(old_root + "/"))
                if not (baseline / target).is_file():
                    raise ValueError("Baseline discovery URL lacks captured target")
                link["href"] = new_root + "/" + target
            elif link.get("rel") in {"agents", "describedby"}:
                canonical = old_root.split("/releases/", 1)[0] + "/"
                target = href.removeprefix(canonical)
                if (
                    href.startswith(canonical)
                    and PurePosixPath(target).name
                    in {"README.md", "AGENTS.md", "LICENSE.md"}
                    and (baseline / _safe_path(target)).is_file()
                ):
                    link["href"] = new_root + "/" + target
        (tree / name).write_bytes(_json(document) + b"\n")
    with _catalog(tree) as connection:
        connection.execute(
            "UPDATE catalog_metadata SET catalog_generation=?,root_href=? WHERE singleton=1",
            (generation, new_root + "/catalog.json"),
        )
        for table, field in [
            ("collections", "catalog_href"),
            ("datasets", "catalog_href"),
            ("files", "catalog_href"),
            ("versions", "collection_href"),
        ]:
            connection.execute(
                f"UPDATE {table} SET {field}=? || substr({field},?) WHERE substr({field},1,?)=?",
                (new_root + "/", len(old_root) + 2, len(old_root) + 1, old_root + "/"),
            )
    apply_catalog_metadata_corrections(tree, corrections)
    if _inherited_projection(baseline, old_root) != _inherited_projection(
        tree, new_root
    ):
        raise ValueError(
            "Metadata revision changed inherited assets or protected dataset facts"
        )
    _validate_closure(tree, new_root)


def _baseline_state(storage: PublishedStorageResource, pointer: ReleasePointer) -> dict:
    prefix = f"releases/{pointer.generation}/"
    if storage.use_local or not storage.bucket:
        snapshots = storage.list_object_snapshots(prefix)
    else:
        snapshots = tuple(
            _native_gcs_snapshot(blob.name, blob)
            for blob in _gcs_client().list_blobs(storage.bucket, prefix=prefix)
        )
    if (
        not snapshots
        or len(snapshots) > MAX_METADATA_FILES
        or sum(s.size for s in snapshots) > MAX_METADATA_BYTES
    ):
        raise ValueError("Baseline discovery bundle exceeds bounded metadata scope")
    result = {}
    for snapshot in snapshots:
        relative = _safe_path(snapshot.key.removeprefix(prefix))
        if not snapshot.key.startswith(prefix) or not (
            PurePosixPath(relative).name
            in {
                "catalog.json",
                "collection.json",
                "README.md",
                "AGENTS.md",
                "LICENSE.md",
            }
            or relative
            in {"_catalog/catalog.sqlite", "_catalog/validation-exceptions.json"}
            or relative.endswith("/metadata/output_dictionary.json")
        ):
            raise ValueError(
                "Baseline release contains unsupported non-discovery objects"
            )
        result[relative] = snapshot.to_dict()
    return result


def _verify_captured_bytes(
    storage: PublishedStorageResource, baseline: Path, snapshots: dict
) -> None:
    """Bind captured metadata to storage identities, including legacy metadata MD5."""
    for relative, snapshot in snapshots.items():
        path = baseline / _safe_path(relative)
        body = path.read_bytes()
        if len(body) != snapshot["size"]:
            raise ValueError("Captured metadata size differs from baseline storage")
        if snapshot.get("sha256"):
            matches = _sha(body) == snapshot["sha256"]
        elif snapshot.get("md5"):
            matches = snapshot["md5"] in _file_md5(path)
        else:
            matches = storage.read_key(snapshot["key"]) == body
        if not matches:
            raise ValueError("Captured metadata bytes differ from baseline storage")


def prepare_metadata_release(
    storage: PublishedStorageResource,
    plan_dir: Path,
    *,
    public_root: str,
    corrections: tuple[CatalogMetadataCorrection, ...],
    baseline_cache: Path | None = None,
) -> dict:
    """Prepare only. Current presence does not independently accept baseline data."""
    _plan_outside_storage(plan_dir, storage)
    validate_evidence_directory(plan_dir)
    if plan_dir.exists() and any(plan_dir.iterdir()):
        raise ValueError("Use a new empty metadata plan directory")
    if not corrections:
        raise ValueError("Metadata revision requires explicit corrections")
    published = storage.model_copy(update={"prefix": ""})
    if published._uses_s3():
        raise ValueError("Metadata revisions support local storage and GCS only")
    before = published.object_snapshot(POINTER_KEY)
    if before is None:
        raise ValueError("Metadata revision requires a current baseline pointer")
    pointer_bytes = published.read_key(POINTER_KEY)
    pointer = ReleasePointer.parse(pointer_bytes)
    snapshots = _baseline_state(published, pointer)
    plan_dir.mkdir(parents=True, exist_ok=True)
    baseline = plan_dir / "baseline"
    for relative, snapshot in snapshots.items():
        body = (
            (baseline_cache / relative).read_bytes()
            if baseline_cache is not None
            else published.read_key(snapshot["key"])
        )
        path = baseline / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
    _verify_captured_bytes(published, baseline, snapshots)
    database = (baseline / "_catalog/catalog.sqlite").read_bytes()
    if len(database) != pointer.size_bytes or _sha(database) != pointer.sha256:
        raise ValueError("Current catalog differs from baseline pointer checksum")
    with _catalog(baseline) as connection:
        if connection.execute(
            "SELECT catalog_generation FROM catalog_metadata"
        ).fetchone() != (pointer.generation,):
            raise ValueError("Baseline pointer and SQLite generation differ")
    if (
        _baseline_state(published, pointer) != snapshots
        or published.object_snapshot(POINTER_KEY) != before
    ):
        raise ValueError("Baseline metadata changed during capture")
    public_root = public_root.rstrip("/")
    old_root = public_root + f"/releases/{pointer.generation}"
    _validate_closure(baseline, old_root, legacy_docs=True)
    generation = str(uuid4())
    new_root = public_root + f"/releases/{generation}"
    _derive(baseline, plan_dir / "tree", old_root, new_root, generation, corrections)
    catalog_body = (plan_dir / "tree/_catalog/catalog.sqlite").read_bytes()
    selected = ReleasePointer(
        generation,
        f"releases/{generation}/_catalog/catalog.sqlite",
        f"releases/{generation}/catalog.json",
        _sha(catalog_body),
        len(catalog_body),
        datetime.now(UTC).isoformat(),
    )
    (plan_dir / "pointer.json").write_bytes(selected.to_bytes())
    (plan_dir / "baseline_pointer.json").write_bytes(pointer_bytes)
    objects = {
        f"releases/{generation}/{key}": {**value, "path": "tree/" + key}
        for key, value in _inventory(plan_dir / "tree").items()
    }
    objects[POINTER_KEY] = {
        "path": "pointer.json",
        "sha256": _sha(selected.to_bytes()),
        "bytes": len(selected.to_bytes()),
    }
    plan = {
        "schema_version": 1,
        "kind": KIND,
        "classification": "prepared bytes; no acceptance",
        "scope": SCOPE,
        "generation": generation,
        "public_root": public_root,
        "destination": _storage_identity(published),
        "implementation_sha256": verifier_implementation_sha256(),
        "baseline": {
            "pointer": json.loads(pointer_bytes),
            "pointer_sha256": _sha(pointer_bytes),
            "pointer_snapshot": before.to_dict(),
            "objects": snapshots,
            "inventory": _inventory(baseline),
        },
        "inherited_projection_sha256": _sha(
            _json(_inherited_projection(baseline, old_root))
        ),
        "corrections": [item.to_dict() for item in corrections],
        "objects": objects,
    }
    write_json_atomic(plan_dir / "metadata_plan.json", plan)
    return plan


def _require_approval(storage: PublishedStorageResource, plan: dict) -> None:
    registry = _registry(None, storage)
    key, body = prepared_plan_approval(plan)
    published_objects = {name: item["sha256"] for name, item in plan["objects"].items()}
    published_objects[key] = _sha(body)
    entries = [
        entry
        for entry in registry.get("metadata_revisions", [])
        if entry.get("destination") == plan["destination"]
        and entry.get("generation") == plan["generation"]
    ]
    if len(entries) != 1:
        raise ReleaseApprovalError(
            "Missing unique independent metadata revision approval"
        )
    entry = entries[0]
    if (
        entry.get("kind") != KIND
        or entry.get("baseline") != plan["baseline"]
        or entry.get("scope") != SCOPE
        or entry.get("published_objects") != published_objects
        or entry.get("implementation_sha256") != plan["implementation_sha256"]
    ):
        raise ReleaseApprovalError(
            "Metadata revision approval differs from exact prepared contract"
        )
    for decision in (
        entry.get("decision", {}),
        entry.get("inherited_baseline_decision", {}),
    ):
        if any(
            not decision.get(field) for field in ("id", "approved_by", "approved_at")
        ):
            raise ReleaseApprovalError(
                "Missing independent metadata/baseline decision identity"
            )


def apply_metadata_release(plan_dir: Path, storage: PublishedStorageResource) -> str:
    """Create metadata objects and CAS pointer last; failures leave unselected orphans.

    GCS CAS protects selection, not unrelated mutable source data objects. Their
    references are inherited without rereading data bytes or reaccepting sources.
    """
    _plan_outside_storage(plan_dir, storage)
    validate_evidence_directory(plan_dir)
    published = storage.model_copy(update={"prefix": ""})
    plan = json.loads((plan_dir / "metadata_plan.json").read_text())
    if (
        plan.get("kind") != KIND
        or plan.get("schema_version") != 1
        or plan.get("scope") != SCOPE
        or plan.get("destination") != _storage_identity(published)
        or plan.get("implementation_sha256") != verifier_implementation_sha256()
        or published._uses_s3()
    ):
        raise ValueError("Metadata plan implementation/destination/scope mismatch")
    pointer_body = (plan_dir / "baseline_pointer.json").read_bytes()
    baseline_pointer = ReleasePointer.parse(pointer_body)
    if (
        _sha(pointer_body) != plan["baseline"]["pointer_sha256"]
        or json.loads(pointer_body) != plan["baseline"]["pointer"]
    ):
        raise ValueError("Captured baseline pointer changed")
    baseline = plan_dir / "baseline"
    if _inventory(baseline) != plan["baseline"]["inventory"]:
        raise ValueError("Captured baseline discovery bytes changed")
    _verify_captured_bytes(published, baseline, plan["baseline"]["objects"])
    catalog = (baseline / "_catalog/catalog.sqlite").read_bytes()
    if (
        _sha(catalog) != baseline_pointer.sha256
        or len(catalog) != baseline_pointer.size_bytes
    ):
        raise ValueError("Captured baseline catalog checksum differs")
    old_root = plan["public_root"] + f"/releases/{baseline_pointer.generation}"
    new_root = plan["public_root"] + f"/releases/{plan['generation']}"
    _validate_closure(baseline, old_root, legacy_docs=True)
    if (
        _sha(_json(_inherited_projection(baseline, old_root)))
        != plan["inherited_projection_sha256"]
    ):
        raise ValueError("Inherited baseline projection changed")
    with tempfile.TemporaryDirectory(prefix="hifld-metadata-replay-") as directory:
        replay = Path(directory).resolve() / "tree"
        _derive(
            baseline,
            replay,
            old_root,
            new_root,
            plan["generation"],
            _corrections(plan["corrections"]),
        )
        if _inventory(replay) != _inventory(plan_dir / "tree"):
            raise ValueError("Prepared metadata differs from allowed correction replay")
    selected = ReleasePointer.parse((plan_dir / "pointer.json").read_bytes())
    database = (plan_dir / "tree/_catalog/catalog.sqlite").read_bytes()
    if (
        selected.generation != plan["generation"]
        or selected.catalog_key
        != f"releases/{plan['generation']}/_catalog/catalog.sqlite"
        or selected.root_key != f"releases/{plan['generation']}/catalog.json"
        or selected.sha256 != _sha(database)
        or selected.size_bytes != len(database)
    ):
        raise ValueError("Prepared pointer differs from corrected catalog")
    expected_inventory = {"metadata_plan.json", "baseline_pointer.json"}
    expected_inventory.update(
        "baseline/" + name for name in plan["baseline"]["inventory"]
    )
    selected_objects = []
    for key, item in plan["objects"].items():
        _safe_path(key)
        path = _safe_path(item["path"])
        if key != POINTER_KEY and (
            not key.startswith(f"releases/{plan['generation']}/")
            or path != "tree/" + key.removeprefix(f"releases/{plan['generation']}/")
        ):
            raise ValueError("Prepared metadata object outside new release")
        if key == POINTER_KEY and path != "pointer.json":
            raise ValueError("Prepared pointer path mismatch")
        body = (plan_dir / path).read_bytes()
        if _sha(body) != item["sha256"] or len(body) != item["bytes"]:
            raise ValueError("Prepared metadata inventory hash/size differs")
        selected_objects.append((key, body))
        expected_inventory.add(path)
    if (
        set(_inventory(plan_dir)) != expected_inventory
        or POINTER_KEY not in plan["objects"]
        or {
            item["path"].removeprefix("tree/")
            for key, item in plan["objects"].items()
            if key != POINTER_KEY
        }
        != set(_inventory(plan_dir / "tree"))
    ):
        raise ValueError(
            "Prepared metadata inventory is incomplete or has extra objects"
        )

    def require_baseline() -> None:
        snapshot = published.object_snapshot(POINTER_KEY)
        if (
            snapshot is None
            or snapshot.to_dict() != plan["baseline"]["pointer_snapshot"]
            or published.read_key(POINTER_KEY) != pointer_body
            or _baseline_state(published, baseline_pointer)
            != plan["baseline"]["objects"]
        ):
            raise ValueError("Baseline metadata/pointer changed since preparation")

    approved_pointer = dict(selected_objects)[POINTER_KEY]
    require_baseline()
    _require_approval(published, plan)
    for key, _ in selected_objects:
        if key != POINTER_KEY and published.object_exists(key):
            raise ValueError("New metadata release object already exists")
    created = {}
    for key, body in selected_objects:
        if key != POINTER_KEY:
            written = published.write_key_if_unchanged(key, body, None)
            created[key] = written
            actual = published.object_snapshot(key)
            if (
                published.read_key(key) != body
                or actual is None
                or actual.generation != written.generation
                or actual.size != written.size
            ):
                raise ValueError(
                    "Uploaded metadata verification failed; generation remains unselected"
                )
    require_baseline()
    uploaded = _baseline_state(published, selected)
    if {
        item["key"]: (item["generation"], item["size"]) for item in uploaded.values()
    } != {
        key: (snapshot.generation, snapshot.size) for key, snapshot in created.items()
    }:
        raise ValueError("New metadata objects changed before pointer commit")
    current = published.object_snapshot(POINTER_KEY)
    if current is None or current.to_dict() != plan["baseline"]["pointer_snapshot"]:
        raise ValueError("Baseline pointer changed at commit")
    # Never delete after an ambiguous write response; readers may already select it.
    published.write_key_if_unchanged(POINTER_KEY, approved_pointer, current)
    return selected.generation


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "apply"))
    parser.add_argument("--plan-dir", type=Path, required=True)
    parser.add_argument("--local-dir", type=Path)
    parser.add_argument("--bucket")
    parser.add_argument("--public-root")
    parser.add_argument("--corrections", type=Path)
    parser.add_argument(
        "--baseline-cache",
        type=Path,
        help="Captured generation tree; verify against actual storage metadata before using.",
    )
    args = parser.parse_args()
    if bool(args.local_dir) == bool(args.bucket):
        parser.error("Choose exactly one --local-dir or --bucket")
    storage = PublishedStorageResource(
        use_local=bool(args.local_dir),
        local_dir=str(args.local_dir or "."),
        bucket=args.bucket,
    )
    if args.command == "prepare":
        if args.public_root is None or args.corrections is None:
            parser.error("prepare requires --public-root and --corrections")
        plan = prepare_metadata_release(
            storage,
            args.plan_dir,
            public_root=args.public_root,
            corrections=_corrections(json.loads(args.corrections.read_text())),
            baseline_cache=args.baseline_cache,
        )
        print(
            json.dumps(
                {
                    "generation": plan["generation"],
                    "scope": SCOPE,
                    "classification": plan["classification"],
                }
            )
        )
    else:
        print(apply_metadata_release(args.plan_dir, storage))


if __name__ == "__main__":
    main()
