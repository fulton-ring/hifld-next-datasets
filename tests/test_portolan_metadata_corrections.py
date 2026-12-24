import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from dagster_hifld.portolan.catalog import (
    CatalogRecord,
    ColumnRecord,
    build_catalog_sqlite,
    render_portolan_tree,
)
from dagster_hifld.portolan.metadata_corrections import (
    CatalogMetadataCorrection,
    apply_catalog_metadata_corrections,
)


class CatalogMetadataCorrectionTests(unittest.TestCase):
    def _tree(self, root):
        records = tuple(
            CatalogRecord(
                "hifld",
                "hospitals-3",
                "hospitals-3",
                version,
                "Hospitals",
                "Hospital locations",
                "non_spatial_source",
                2,
                (),
                columns=(
                    ColumnRecord(
                        "ID",
                        "string",
                        0,
                        False,
                        description="Original source identifier",
                    ),
                ),
            )
            for version in ("v1.0.0", "v1.1.0")
        )
        (root / "_catalog").mkdir(parents=True)
        build_catalog_sqlite(root / "_catalog/catalog.sqlite", records)
        render_portolan_tree(root, records)

    def test_schema_correction_config_is_rejected_without_writes(self):
        from dagster_hifld.portolan.metadata_release import _corrections

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._tree(root)
            before = {
                p.relative_to(root): p.read_bytes()
                for p in root.rglob("*") if p.is_file()
            }
            for field in ("column_renames", "column_descriptions"):
                for value in ([], [["ID", "source_ID"]]):
                    with self.subTest(field=field, value=value), self.assertRaises(TypeError):
                        corrections = _corrections([{
                            "version_path": "hifld/hospitals-3/hospitals-3/v1.1.0",
                            "reason": "Legacy schema edit",
                            field: value,
                        }])
                        apply_catalog_metadata_corrections(root, corrections)
            self.assertEqual(before, {
                p.relative_to(root): p.read_bytes()
                for p in root.rglob("*") if p.is_file()
            })

    def test_display_correction_preserves_schema_dictionaries_and_links(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._tree(root)
            correction = CatalogMetadataCorrection(
                "hifld/hospitals-3/hospitals-3/v1.1.0",
                "Verified metadata correction",
                title="Hospital sites",
                description="Locations, not service availability",
            )
            path = root / correction.version_path / "collection.json"
            before = json.loads(path.read_text())
            dictionary = path.parent / "metadata/data_dictionary.json"
            dictionary.parent.mkdir(exist_ok=True)
            dictionary.write_bytes(b'{"authored": "unchanged"}')
            with sqlite3.connect(root / "_catalog/catalog.sqlite") as connection:
                columns_before = connection.execute("SELECT * FROM columns").fetchall()
            apply_catalog_metadata_corrections(root, (correction,))
            document = json.loads(
                (root / correction.version_path / "collection.json").read_text()
            )
            self.assertEqual(document["title"], correction.title)
            self.assertEqual(document["table:columns"], before["table:columns"])
            self.assertEqual(document["links"], before["links"])
            self.assertEqual(document["assets"], before["assets"])
            self.assertEqual(dictionary.read_bytes(), b'{"authored": "unchanged"}')
            self.assertFalse((path.parent / "metadata/output_dictionary.json").exists())
            with sqlite3.connect(root / "_catalog/catalog.sqlite") as connection:
                self.assertEqual(connection.execute("SELECT * FROM columns").fetchall(), columns_before)
                self.assertEqual(
                    connection.execute(
                        "SELECT title,description FROM files"
                    ).fetchone(),
                    (correction.title, correction.description),
                )
                self.assertEqual(
                    connection.execute("SELECT title FROM file_fts").fetchone()[0],
                    correction.title,
                )
            self.assertIn(
                correction.title,
                (root / correction.version_path / "README.md").read_text(),
            )

    def test_historical_title_correction_does_not_retitle_current_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._tree(root)
            correction = CatalogMetadataCorrection(
                "hifld/hospitals-3/hospitals-3/v1.0.0",
                "Historical identity correction",
                title="Historical hospital title",
            )
            apply_catalog_metadata_corrections(root, (correction,))
            file_document = json.loads(
                (root / "hifld/hospitals-3/hospitals-3/catalog.json").read_text()
            )
            dataset_document = json.loads(
                (root / "hifld/hospitals-3/catalog.json").read_text()
            )
            self.assertEqual(file_document["title"], "Hospitals")
            self.assertEqual(
                [
                    link["title"]
                    for link in dataset_document["links"]
                    if link["rel"] == "child"
                ],
                ["Hospitals"],
            )
            self.assertIn(
                "Historical hospital title",
                [
                    link["title"]
                    for link in file_document["links"]
                    if link["rel"] == "child"
                ],
            )

    def test_metadata_only_bundle_preserves_accepted_bytes_and_projects_corrections(
        self,
    ):
        from dagster_hifld.portolan.release import ReleasePointer
        from dagster_hifld.portolan.workflow import (
            PortolanPublishRequest,
            prepare_portolan_release_bundle,
        )
        from dagster_hifld.resources import PublishedStorageResource

        with tempfile.TemporaryDirectory(dir=Path(tempfile.gettempdir()).resolve()) as directory:
            base = Path(directory)
            published_root = base / "published"
            generation = str(uuid4())
            accepted_tree = published_root / "releases" / generation
            self._tree(accepted_tree)
            database = accepted_tree / "_catalog/catalog.sqlite"
            with sqlite3.connect(database) as connection:
                connection.execute(
                    "UPDATE catalog_metadata SET catalog_generation = ?", (generation,)
                )
                original_root_title = connection.execute(
                    "SELECT root_title FROM catalog_metadata"
                ).fetchone()[0]
            original_catalog = database.read_bytes()
            pointer = ReleasePointer(
                generation,
                f"releases/{generation}/_catalog/catalog.sqlite",
                f"releases/{generation}/catalog.json",
                hashlib.sha256(original_catalog).hexdigest(),
                len(original_catalog),
                "2026-12-23T00:00:00Z",
            )
            (published_root / "_catalog").mkdir()
            (published_root / "_catalog/current.json").write_bytes(pointer.to_bytes())
            store = PublishedStorageResource(
                local_dir=str(published_root), use_local=True, prefix=""
            )
            request = PortolanPublishRequest(
                "hifld",
                "hospitals-3",
                "hospitals-3",
                "v1.1.0",
                "Hospitals",
                "Hospital locations",
                "Agency",
                public_root="https://example.test/storage",
            )
            correction = CatalogMetadataCorrection(
                "hifld/hospitals-3/hospitals-3/v1.1.0",
                "Verified description evidence",
                description="Verified display description",
            )
            plan_dir = base / "plan"
            plan = prepare_portolan_release_bundle(
                (), request, store, plan_dir, metadata_corrections=(correction,)
            )
            self.assertEqual(
                (published_root / "_catalog/current.json").read_bytes(),
                pointer.to_bytes(),
            )
            self.assertEqual(database.read_bytes(), original_catalog)
            with sqlite3.connect(
                plan_dir / "tree/_catalog/catalog.sqlite"
            ) as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT name FROM columns WHERE version_path = ?",
                        (correction.version_path,),
                    ).fetchone()[0],
                    "ID",
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT root_title FROM catalog_metadata"
                    ).fetchone()[0],
                    original_root_title,
                )
            output = f"tree/{correction.version_path}/metadata/output_dictionary.json"
            self.assertNotIn(output, {item["path"] for item in plan["objects"]})
            self.assertEqual(
                plan["metadata_corrections"][0]["version_path"], correction.version_path
            )
