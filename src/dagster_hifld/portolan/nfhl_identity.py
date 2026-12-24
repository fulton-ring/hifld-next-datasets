"""Identity correction for the legacy NFHL high-water-mark archive."""

from collections.abc import Iterable

LEGACY_FLOOD_ZONE_VERSION_PATH = "hifld/nfhl/flood-hazard-zones-1/v1.0.0"
LEGACY_FLOOD_ZONE_TITLE = "High Water Marks (legacy NFHL archive)"
LEGACY_FLOOD_ZONE_DESCRIPTION = (
    "This legacy archive contains high-water-mark points, not flood hazard zone polygons. "
    "It was previously mislabeled 'Flood Hazard Zones'. The original archive path and "
    "data are retained for pinned consumers; this metadata correction does not change "
    "the features or establish current flood risk. Fields include HWM_ID, HWM_SOURCE, "
    "EVENT_DT and ELEV. FEMA distinguishes High Water Marks (NFHL MapServer layer 12, "
    "points) from Flood Hazard Zones (layer 28, polygons): "
    "https://hazards.fema.gov/arcgis/rest/services/public/NFHL/MapServer/12 and "
    "https://hazards.fema.gov/arcgis/rest/services/public/NFHL/MapServer/28."
)


def validate_nfhl_flood_zone_identity(
    version_path: str,
    title: str,
    geometry_type: str | None,
    column_names: Iterable[str],
) -> None:
    """Reject recreating the known archive mislabel without altering source data."""
    if not version_path.startswith("hifld/nfhl/flood-hazard-zones-1/"):
        return
    if not title.strip().casefold().startswith("flood hazard zones"):
        return
    names = set(column_names)
    if geometry_type in {"Point", "MultiPoint"} or {"HWM_ID", "HWM_SOURCE"} <= names:
        raise ValueError(
            f"nfhl_flood_zone_identity_mismatch:{version_path}: "
            "high-water-mark points must not be labeled Flood Hazard Zones"
        )
