"""Prepare reviewed archive metadata corrections without writing published data."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from dagster_hifld.portolan.metadata_corrections import CatalogMetadataCorrection
from dagster_hifld.portolan.nfhl_identity import (
    LEGACY_FLOOD_ZONE_DESCRIPTION,
    LEGACY_FLOOD_ZONE_TITLE,
    LEGACY_FLOOD_ZONE_VERSION_PATH,
)
from dagster_hifld.portolan.workflow import (
    PortolanPublishRequest,
    prepare_portolan_release_bundle,
)
from dagster_hifld.resources import PublishedStorageResource


def spike_metadata_corrections(
    current_tree: Path,
) -> tuple[CatalogMetadataCorrection, ...]:
    territory_version = "hifld/electric-retail-service-territories/electric-retail-service-territories/v1.0.0"
    territory = json.loads(
        (current_tree / territory_version / "collection.json").read_text()
    )
    quality = territory["hifld:quality"]
    if (
        quality.get("invalid_geometry_count") != 254
        or quality.get("passed") is not False
    ):
        raise ValueError(
            "Retail territory quality evidence differs from reviewed archive"
        )
    return (
        CatalogMetadataCorrection(
            "hifld/hospitals-3/hospitals-3/v1.1.0",
            "The published v1.1.0 GeoParquet physical schema uses source_ID; the original source/tile schema uses ID. See agent-content-demos#267.",
            column_renames=(("ID", "source_ID"),),
        ),
        CatalogMetadataCorrection(
            LEGACY_FLOOD_ZONE_VERSION_PATH,
            "Published Point geometry and HWM_ID/HWM_SOURCE fields identify high-water marks. FEMA NFHL layer12 is High Water Marks; layer28 is Flood Hazard Zones. See agent-content-demos#182.",
            title=LEGACY_FLOOD_ZONE_TITLE,
            description=LEGACY_FLOOD_ZONE_DESCRIPTION,
        ),
        CatalogMetadataCorrection(
            "hifld/private-schools/private-schools/v1.0.0",
            "Observed archived COUNTYFIPS values mix county+state and state+county ordering; original values are preserved. See agent-content-demos#243.",
            column_descriptions=(
                (
                    "COUNTYFIPS",
                    "Raw archived source code with mixed ordering; not a validated five-digit Census county GEOID. Maine examples include Aroostook 00323 and Penobscot 01923 (county+state), but Washington 23029 (state+county). Preserve leading zeros; verify county name and state before joining, and do not reverse every value. Geography vintage is not established by this field.",
                ),
            ),
        ),
        CatalogMetadataCorrection(
            territory_version,
            "Expose the existing failed geometry-quality result to analytical readers; no geometry repair or source data change. See agent-content-demos#279.",
            description=territory["description"]
            + "\n\nGeometry quality warning: this archived version reports 254 invalid geometries among 2,931 features and quality_check_passed=false. Review the quality manifest before spatial predicates or area analysis. Original geometries are preserved; repair can change topology and area.",
        ),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--published-dir", type=Path, required=True)
    parser.add_argument("--plan-dir", type=Path, required=True)
    parser.add_argument(
        "--public-root", default="https://hifld.publicenvirodata.org/storage"
    )
    args = parser.parse_args()
    published = PublishedStorageResource(
        local_dir=str(args.published_dir), use_local=True, prefix=""
    )
    pointer = json.loads((args.published_dir / "_catalog/current.json").read_text())
    current_tree = args.published_dir / "releases" / pointer["generation"]
    corrections = spike_metadata_corrections(current_tree)
    request = PortolanPublishRequest(
        "hifld",
        "hospitals-3",
        "hospitals-3",
        "v1.1.0",
        "Hospitals",
        "Hospital locations",
        "HIFLD",
        public_root=args.public_root,
    )
    plan = prepare_portolan_release_bundle(
        (), request, published, args.plan_dir, metadata_corrections=corrections
    )
    print(
        json.dumps(
            {
                "generation": plan["generation"],
                "objects": len(plan["objects"]),
                "classification": plan["classification"],
            }
        )
    )


if __name__ == "__main__":
    main()
