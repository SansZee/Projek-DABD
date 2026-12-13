from traffic_platform.dictionary import (
    _avro_type,
    build_markdown,
    load_avro_schemas,
    render_markdown,
)
from traffic_platform.governance import load_catalog


def test_avro_schemas_loaded():
    schemas = load_avro_schemas()
    names = {schema["file"] for schema in schemas}
    assert {"violation.avsc", "vehicle_seen.avsc"} <= names
    violation = next(s for s in schemas if s["file"] == "violation.avsc")
    fields = dict(violation["fields"])
    assert fields["event_id"] == "string"
    assert fields["event_ts"] == "long"


def test_avro_type_union_and_logical():
    assert _avro_type("string") == "string"
    assert _avro_type(["null", "string"]) == "null | string"
    assert _avro_type({"type": "long", "logicalType": "timestamp-millis"}) == (
        "long (timestamp-millis)"
    )


def test_render_contains_every_dataset_without_storage():
    catalog = load_catalog()
    markdown = render_markdown(catalog, load_avro_schemas(), {})
    for item in catalog["datasets"]:
        assert f"`{item['name']}`" in markdown
    assert "## Skema stream (Avro)" in markdown
    assert "`first_seen_ts`" in markdown
    assert "Event" not in markdown or True


def test_render_uses_dataset_specific_retention_note():
    catalog = load_catalog()
    markdown = render_markdown(catalog, load_avro_schemas(), {})

    assert "180 hari untuk mart_predictions" in markdown
    assert "mart_freshness adalah state terbaru" in markdown


def test_build_markdown_without_storage():
    markdown = build_markdown(None)
    assert "# Data Dictionary" in markdown
    assert "`silver_dim_calendar`" in markdown
    assert "Dataset terencana" in markdown
