import copy

from traffic_platform.governance import load_catalog, validate_catalog
from traffic_platform.ops import git_commit


def test_catalog_is_valid():
    catalog = load_catalog()
    assert catalog["version"] == 1
    assert validate_catalog(catalog) == []
    names = [item["name"] for item in catalog["datasets"]]
    assert len(names) == len(set(names))
    assert sum(1 for item in catalog["datasets"] if item["status"] == "active") >= 8
    assert all(item["schema"] for item in catalog["datasets"])
    assert any(item["path"] == "s3://traffic/bronze" for item in catalog["datasets"])


def test_catalog_detects_missing_field_and_duplicate():
    catalog = load_catalog()
    broken = copy.deepcopy(catalog)
    del broken["datasets"][0]["owner"]
    broken["datasets"][1]["name"] = broken["datasets"][0]["name"]
    errors = validate_catalog(broken)
    assert any("field kurang" in error for error in errors)
    assert any("duplikat" in error for error in errors)


def test_catalog_layers_and_status_are_known():
    catalog = load_catalog()
    for item in catalog["datasets"]:
        assert item["layer"] in {"bronze", "silver", "gold", "ops", "serving"}
        assert item["status"] in {"active", "planned"}
        assert item["classification"] in {"public", "internal"}


def test_git_commit_shape():
    commit = git_commit()
    assert commit == "unknown" or 7 <= len(commit) <= 40


def test_pipeline_schema_error_is_string():
    from traffic_platform.ops import PIPELINE_SCHEMA

    assert str(PIPELINE_SCHEMA.field("error").type) == "string"
    assert str(PIPELINE_SCHEMA.field("run_id").type) == "string"
