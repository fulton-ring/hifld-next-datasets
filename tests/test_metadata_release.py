"""Synthetic acceptance decisions here never authorize a real release."""

import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from dagster_hifld.portolan.catalog import (
    AssetRecord,
    CatalogRecord,
    ColumnRecord,
    build_catalog_sqlite,
    render_portolan_tree,
)
from dagster_hifld.portolan.metadata_corrections import (
    CatalogMetadataCorrection,
    apply_catalog_metadata_corrections,
)
from dagster_hifld.portolan.metadata_release import (
    KIND,
    POINTER_KEY,
    SCOPE,
    _corrections,
    _derive,
    apply_metadata_release,
    prepare_metadata_release,
)
from dagster_hifld.portolan.release import ReleasePointer
from dagster_hifld.portolan.workflow import prepared_plan_approval
from dagster_hifld.release_approval import ReleaseApprovalError
from dagster_hifld.resources import PublishedStorageResource

PUBLIC = "https://example.invalid/data"
VERSION = "hifld/hospitals-3/hospitals-3/v1.1.0"


def fixture(root):
    published = PublishedStorageResource(
        use_local=True, local_dir=str(root / "published")
    )
    generation = str(uuid4())
    tree = root / "published/releases" / generation
    record = CatalogRecord(
        "hifld",
        "hospitals-3",
        "hospitals-3",
        "v1.1.0",
        "Hospitals",
        "Original description",
        "non_spatial_source",
        2,
        (
            AssetRecord(
                "geoparquet",
                "geoparquet",
                "Legacy data",
                PUBLIC + "/original.parquet",
                "application/vnd.apache.parquet",
                17,
                None,
                object_key="legacy/original.parquet",
            ),
        ),
        columns=(ColumnRecord("ID", "string", 0, False),),
    )
    release_root = PUBLIC + "/releases/" + generation
    build_catalog_sqlite(
        tree / "_catalog/catalog.sqlite",
        (record,),
        catalog_generation=generation,
        root_href=release_root + "/catalog.json",
    )
    render_portolan_tree(tree, (record,), public_root=release_root)
    data = (tree / "_catalog/catalog.sqlite").read_bytes()
    pointer = ReleasePointer(
        generation,
        f"releases/{generation}/_catalog/catalog.sqlite",
        f"releases/{generation}/catalog.json",
        hashlib.sha256(data).hexdigest(),
        len(data),
        "2026-12-23T00:00:00+00:00",
    )
    published.write_key(POINTER_KEY, pointer.to_bytes())
    correction = CatalogMetadataCorrection(
        VERSION,
        "Verified display title correction.",
        title="Hospital sites",
    )
    plan_dir = root / "plan"
    plan = prepare_metadata_release(
        published, plan_dir, public_root=PUBLIC, corrections=(correction,)
    )
    return published, plan_dir, plan


def approve(root, plan):
    key, contents = prepared_plan_approval(plan)
    objects = {name: item["sha256"] for name, item in plan["objects"].items()}
    objects[key] = hashlib.sha256(contents).hexdigest()
    entry = {
        "kind": KIND,
        "destination": plan["destination"],
        "generation": plan["generation"],
        "scope": SCOPE,
        "baseline": plan["baseline"],
        "published_objects": objects,
        "implementation_sha256": plan["implementation_sha256"],
        "decision": {
            "id": "synthetic-metadata",
            "approved_by": "test-only",
            "approved_at": "2026-12-23",
        },
        "inherited_baseline_decision": {
            "id": "synthetic-inheritance",
            "approved_by": "test-only",
            "approved_at": "2026-12-23",
        },
    }
    path = root / "independent-registry.json"
    path.write_text(
        json.dumps({"schema_version": 1, "releases": [], "metadata_revisions": [entry]})
    )
    return path


class MetadataReleaseTests(unittest.TestCase):
    def test_exact_independent_revision_selects_last_and_preserves_legacy_assets(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, plan_dir, plan = fixture(root)
            before = published.read_key(POINTER_KEY)
            self.assertEqual(json.loads(before), plan["baseline"]["pointer"])
            old_tree = plan_dir / "baseline"
            with sqlite3.connect(old_tree / "_catalog/catalog.sqlite") as connection:
                assets = connection.execute("SELECT * FROM assets").fetchall()
                self.assertIsNone(assets[0][9])
            registry = approve(root, plan)
            writes = []
            original = PublishedStorageResource.write_key_if_unchanged

            def record_write(storage, key, body, expected):
                writes.append(key)
                return original(storage, key, body, expected)

            with (
                patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                patch.object(
                    PublishedStorageResource, "write_key_if_unchanged", record_write
                ),
            ):
                self.assertEqual(
                    apply_metadata_release(plan_dir, published), plan["generation"]
                )
            self.assertEqual(writes[-1], POINTER_KEY)
            selected = ReleasePointer.parse(published.read_key(POINTER_KEY))
            self.assertEqual(selected.generation, plan["generation"])
            with sqlite3.connect(
                Path(published.local_dir) / selected.catalog_key
            ) as connection:
                self.assertEqual(
                    connection.execute("SELECT name FROM columns").fetchall(),
                    [("ID",)],
                )
                self.assertEqual(
                    connection.execute("SELECT * FROM assets").fetchall(), assets
                )
            self.assertFalse(
                (
                    plan_dir / "tree" / VERSION / "metadata/output_dictionary.json"
                ).is_file()
            )

    def test_missing_approval_cannot_write(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, plan_dir, _ = fixture(root)
            before = {
                key: published.object_snapshot(key) for key in published.list_prefix()
            }
            with (
                patch.dict(os.environ, {}, clear=True),
                self.assertRaises(ReleaseApprovalError),
            ):
                apply_metadata_release(plan_dir, published)
            self.assertEqual(
                before,
                {
                    key: published.object_snapshot(key)
                    for key in published.list_prefix()
                },
            )

    def test_repinned_asset_rights_count_or_unrequested_metadata_mutation_is_rejected(
        self,
    ):
        for field, value in [
            ("assets", {}),
            ("license", "changed"),
            ("hifld:feature_count", 999),
            ("description", "unrequested"),
        ]:
            with self.subTest(field=field), tempfile.TemporaryDirectory() as directory:
                root = Path(directory).resolve()
                published, plan_dir, plan = fixture(root)
                path = plan_dir / "tree" / VERSION / "collection.json"
                document = json.loads(path.read_text())
                document[field] = value
                path.write_text(json.dumps(document))
                key = f"releases/{plan['generation']}/{VERSION}/collection.json"
                plan["objects"][key].update(
                    sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                    bytes=path.stat().st_size,
                )
                (plan_dir / "metadata_plan.json").write_text(json.dumps(plan))
                registry = approve(root, plan)
                with (
                    patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                    self.assertRaisesRegex(ValueError, "correction replay"),
                ):
                    apply_metadata_release(plan_dir, published)

    def test_pointer_race_before_or_during_writes_preserves_newer_pointer(self):
        for during in [False, True]:
            with (
                self.subTest(during=during),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory).resolve()
                published, plan_dir, plan = fixture(root)
                registry = approve(root, plan)
                changed = b"newer writer selected a different pointer"
                original = PublishedStorageResource.write_key_if_unchanged
                raced = []

                def race(storage, key, body, expected):
                    output = original(storage, key, body, expected)
                    if key != POINTER_KEY and not raced:
                        raced.append(True)
                        storage.write_key(POINTER_KEY, changed)
                    return output

                if not during:
                    published.write_key(POINTER_KEY, changed)
                with (
                    patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                    patch.object(
                        PublishedStorageResource, "write_key_if_unchanged", race
                    ),
                    self.assertRaisesRegex(ValueError, "Baseline"),
                ):
                    apply_metadata_release(plan_dir, published)
                self.assertEqual(published.read_key(POINTER_KEY), changed)

    def test_changed_baseline_metadata_or_missing_closure_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, plan_dir, plan = fixture(root)
            registry = approve(root, plan)
            prefix = "releases/" + plan["baseline"]["pointer"]["generation"]
            published.write_key(prefix + "/README.md", b"changed after plan")
            with (
                patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                self.assertRaisesRegex(ValueError, "Baseline metadata"),
            ):
                apply_metadata_release(plan_dir, published)

    def test_protected_asset_change_inside_derivation_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            _, plan_dir, plan = fixture(root)

            def tamper(tree, corrections):
                apply_catalog_metadata_corrections(tree, corrections)
                with sqlite3.connect(tree / "_catalog/catalog.sqlite") as connection:
                    connection.execute('UPDATE assets SET title="changed"')

            old_root = PUBLIC + "/releases/" + plan["baseline"]["pointer"]["generation"]
            new_root = PUBLIC + "/releases/" + plan["generation"]
            with (
                patch(
                    "dagster_hifld.portolan.metadata_release.apply_catalog_metadata_corrections",
                    tamper,
                ),
                self.assertRaisesRegex(ValueError, "inherited assets"),
            ):
                _derive(
                    plan_dir / "baseline",
                    root / "tampered-tree",
                    old_root,
                    new_root,
                    plan["generation"],
                    _corrections(plan["corrections"]),
                )

    def test_complete_column_schema_is_protected_during_derivation(self):
        mutations = (
            ("sqlite", "name", "renamed"),
            ("sqlite", "description", "Changed annotation"),
            ("sqlite", "data_type", "integer"),
            ("stac", "name", "renamed"),
            ("stac", "description", "Changed annotation"),
            ("stac", "type", "integer"),
            ("stac", "numUniqueValues", 999),
        )
        for location, field, value in mutations:
            with (
                self.subTest(location=location, field=field),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory).resolve()
                _, plan_dir, plan = fixture(root)

                def tamper(tree, corrections):
                    apply_catalog_metadata_corrections(tree, corrections)
                    if location == "sqlite":
                        with sqlite3.connect(
                            tree / "_catalog/catalog.sqlite"
                        ) as connection:
                            connection.execute(
                                f"UPDATE columns SET {field} = ?", (value,)
                            )
                    else:
                        path = tree / VERSION / "collection.json"
                        document = json.loads(path.read_text())
                        document["table:columns"][0][field] = value
                        path.write_text(json.dumps(document))

                with (
                    patch(
                        "dagster_hifld.portolan.metadata_release.apply_catalog_metadata_corrections",
                        tamper,
                    ),
                    self.assertRaisesRegex(ValueError, "inherited assets"),
                ):
                    _derive(
                        plan_dir / "baseline",
                        root / "tampered-tree",
                        PUBLIC + "/releases/" + plan["baseline"]["pointer"]["generation"],
                        PUBLIC + "/releases/" + plan["generation"],
                        plan["generation"],
                        _corrections(plan["corrections"]),
                    )

    def test_incomplete_baseline_is_not_accepted_by_listing_alone(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, _, plan = fixture(root)
            path = (
                Path(published.local_dir)
                / "releases"
                / plan["baseline"]["pointer"]["generation"]
                / VERSION
                / "collection.json"
            )
            path.unlink()
            with self.assertRaisesRegex(ValueError, "closure differs"):
                prepare_metadata_release(
                    published,
                    root / "incomplete",
                    public_root=PUBLIC,
                    corrections=(
                        CatalogMetadataCorrection(VERSION, "Reason", title="Updated"),
                    ),
                )

    def test_repinned_capture_cannot_relabel_baseline_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, plan_dir, plan = fixture(root)
            relative = VERSION + "/collection.json"
            path = plan_dir / "baseline" / relative
            path.write_bytes(path.read_bytes() + b"\n")
            plan["baseline"]["inventory"][relative] = {
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "bytes": path.stat().st_size,
            }
            (plan_dir / "metadata_plan.json").write_text(json.dumps(plan))
            registry = approve(root, plan)
            with (
                patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                self.assertRaisesRegex(ValueError, "Captured metadata"),
            ):
                apply_metadata_release(plan_dir, published)

    def test_pointer_cas_race_and_partial_upload_never_delete_or_replace_baseline(self):
        for at_commit in [False, True]:
            with (
                self.subTest(at_commit=at_commit),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory).resolve()
                published, plan_dir, plan = fixture(root)
                registry = approve(root, plan)
                before = published.read_key(POINTER_KEY)
                original = PublishedStorageResource.write_key_if_unchanged
                changed = b"concurrent writer"
                writes = []

                def fail(storage, key, body, expected):
                    writes.append(key)
                    if at_commit and key == POINTER_KEY:
                        storage.write_key(POINTER_KEY, changed)
                    if not at_commit and len(writes) == 2:
                        raise RuntimeError("injected upload failure")
                    return original(storage, key, body, expected)

                with (
                    patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                    patch.object(
                        PublishedStorageResource, "write_key_if_unchanged", fail
                    ),
                    self.assertRaises((RuntimeError, ValueError)),
                ):
                    apply_metadata_release(plan_dir, published)
                self.assertEqual(
                    published.read_key(POINTER_KEY), changed if at_commit else before
                )
                self.assertTrue(published.list_prefix("releases/" + plan["generation"]))
                self.assertTrue(
                    published.list_prefix(
                        "releases/" + plan["baseline"]["pointer"]["generation"]
                    )
                )

    def test_independent_baseline_decision_and_exact_plan_are_required(self):
        for mutation in ["decision", "plan"]:
            with (
                self.subTest(mutation=mutation),
                tempfile.TemporaryDirectory() as directory,
            ):
                root = Path(directory).resolve()
                published, plan_dir, plan = fixture(root)
                registry = approve(root, plan)
                value = json.loads(registry.read_text())
                if mutation == "decision":
                    value["metadata_revisions"][0]["inherited_baseline_decision"] = {}
                else:
                    key, _ = prepared_plan_approval(plan)
                    value["metadata_revisions"][0]["published_objects"][key] = "0" * 64
                registry.write_text(json.dumps(value))
                with (
                    patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                    self.assertRaises(ReleaseApprovalError),
                ):
                    apply_metadata_release(plan_dir, published)

    def test_cloud_write_snapshot_without_sha_metadata_matches_same_generation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, plan_dir, plan = fixture(root)
            registry = approve(root, plan)
            original = PublishedStorageResource.write_key_if_unchanged

            def cloud_shape(storage, key, body, expected):
                return replace(original(storage, key, body, expected), sha256=None)

            with (
                patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                patch.object(
                    PublishedStorageResource, "write_key_if_unchanged", cloud_shape
                ),
            ):
                self.assertEqual(
                    apply_metadata_release(plan_dir, published), plan["generation"]
                )

    def test_pointer_file_mutation_after_preflight_cannot_change_approved_commit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, plan_dir, plan = fixture(root)
            registry = approve(root, plan)
            approved = (plan_dir / "pointer.json").read_bytes()
            original = PublishedStorageResource.write_key_if_unchanged

            def mutate(storage, key, body, expected):
                if key != POINTER_KEY:
                    (plan_dir / "pointer.json").write_bytes(b"unapproved pointer")
                return original(storage, key, body, expected)

            with (
                patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                patch.object(
                    PublishedStorageResource, "write_key_if_unchanged", mutate
                ),
            ):
                apply_metadata_release(plan_dir, published)
            self.assertEqual(published.read_key(POINTER_KEY), approved)

    def test_previously_uploaded_metadata_mutation_cannot_be_selected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, plan_dir, plan = fixture(root)
            registry = approve(root, plan)
            before = published.read_key(POINTER_KEY)
            original = PublishedStorageResource.write_key_if_unchanged
            written = []

            def mutate(storage, key, body, expected):
                output = original(storage, key, body, expected)
                written.append(key)
                if len(written) == 2:
                    storage.write_key(written[0], b"unapproved uploaded bytes")
                return output

            with (
                patch.dict(os.environ, {"HIFLD_RELEASE_APPROVALS": str(registry)}),
                patch.object(
                    PublishedStorageResource, "write_key_if_unchanged", mutate
                ),
                self.assertRaisesRegex(ValueError, "New metadata objects changed"),
            ):
                apply_metadata_release(plan_dir, published)
            self.assertEqual(published.read_key(POINTER_KEY), before)

    def test_cached_capture_uses_actual_storage_identity_and_rejects_changed_bytes(
        self,
    ):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            published, plan_dir, _ = fixture(root)
            original = PublishedStorageResource.read_key

            def no_baseline_download(storage, key):
                if key != POINTER_KEY:
                    raise AssertionError("Cache should avoid baseline body downloads")
                return original(storage, key)

            correction = CatalogMetadataCorrection(
                VERSION, "Reason", title="Hospital sites"
            )
            with patch.object(
                PublishedStorageResource, "read_key", no_baseline_download
            ):
                candidate = prepare_metadata_release(
                    published,
                    root / "cached",
                    public_root=PUBLIC,
                    corrections=(correction,),
                    baseline_cache=plan_dir / "baseline",
                )
            self.assertEqual(candidate["destination"]["backend"], "local")
            (plan_dir / "baseline/README.md").write_bytes(b"changed cache")
            with self.assertRaisesRegex(ValueError, "Captured metadata"):
                prepare_metadata_release(
                    published,
                    root / "bad-cache",
                    public_root=PUBLIC,
                    corrections=(correction,),
                    baseline_cache=plan_dir / "baseline",
                )

    def test_file_version_selection_is_protected_during_derivation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            _, plan_dir, plan = fixture(root)

            def tamper(tree, corrections):
                apply_catalog_metadata_corrections(tree, corrections)
                with sqlite3.connect(tree / "_catalog/catalog.sqlite") as connection:
                    connection.execute("UPDATE files SET latest_version='v99.0.0'")

            old_root = PUBLIC + "/releases/" + plan["baseline"]["pointer"]["generation"]
            new_root = PUBLIC + "/releases/" + plan["generation"]
            with (
                patch(
                    "dagster_hifld.portolan.metadata_release.apply_catalog_metadata_corrections",
                    tamper,
                ),
                self.assertRaisesRegex(ValueError, "protected dataset facts"),
            ):
                _derive(
                    plan_dir / "baseline",
                    root / "tampered-selection",
                    old_root,
                    new_root,
                    plan["generation"],
                    _corrections(plan["corrections"]),
                )

    def test_prepared_pointer_uses_the_webapp_utc_timestamp_contract(self):
        # The webapp's z.string().datetime() rejects numeric UTC offsets.
        with tempfile.TemporaryDirectory() as directory:
            _, plan_dir, _ = fixture(Path(directory).resolve())
            pointer = json.loads((plan_dir / "pointer.json").read_text())
            self.assertRegex(
                pointer["published_at"],
                r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$",
            )
