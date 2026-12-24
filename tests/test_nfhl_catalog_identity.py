"""Regression for the published legacy NFHL high-water-mark archive label."""

import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from dagster_hifld.portolan.catalog import (
    CatalogRecord,
    ColumnRecord,
    build_catalog_sqlite,
    render_portolan_tree,
    update_catalog_sqlite,
)


def legacy_record():
    # Published generation 4e84cee6: these are the real archive's schema/identity.
    return CatalogRecord(
        collection_slug="hifld",
        dataset_slug="nfhl",
        file_slug="flood-hazard-zones-1",
        version_label="v1.0.0",
        title="Flood Hazard Zones",
        description="FEMA NFHL",
        spatial_status="spatial",
        feature_count=720,
        assets=(),
        geometry_type="Point",
        columns=tuple(
            ColumnRecord(name=name, data_type="string", ordinal=i, nullable=True)
            for i, name in enumerate(("HWM_ID", "HWM_SOURCE", "EVENT_DT", "ELEV"))
        ),
    )


class NfhlCatalogIdentityTests(unittest.TestCase):
    def test_publishing_rejects_high_water_marks_labeled_flood_hazard_zones(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            build_catalog_sqlite(root / "catalog.sqlite", ())
            for publish in (
                lambda: render_portolan_tree(root, (legacy_record(),)),
                lambda: build_catalog_sqlite(
                    root / "catalog.sqlite", (legacy_record(),)
                ),
                lambda: update_catalog_sqlite(
                    root / "catalog.sqlite", (legacy_record(),)
                ),
            ):
                with (
                    self.subTest(publish=publish),
                    self.assertRaisesRegex(
                        ValueError, "nfhl_flood_zone_identity_mismatch"
                    ),
                ):
                    publish()

    def test_truthful_historical_label_preserves_pinned_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            record = replace(legacy_record(), title="High Water Marks (legacy archive)")
            render_portolan_tree(root, (record,))
            build_catalog_sqlite(root / "catalog.sqlite", (record,))
            path = root / record.version_path / "collection.json"
            collection = json.loads(path.read_text())
            self.assertEqual(collection["title"], record.title)
            self.assertEqual(collection["hifld:geometry_type"], "Point")
            self.assertEqual(collection["hifld:feature_count"], 720)

    def test_true_flood_zone_polygons_are_accepted(self):
        record = replace(
            legacy_record(),
            geometry_type="Polygon",
            columns=(ColumnRecord("FLD_AR_ID", "string", 0, True),),
        )
        with tempfile.TemporaryDirectory() as directory:
            render_portolan_tree(Path(directory), (record,))
