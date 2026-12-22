from traffic_platform import checks, governance
from traffic_platform.governance import _parse_s3, check_storage, main, validate_catalog


def test_parse_s3():
    assert _parse_s3("s3://traffic/silver/dim_camera") == (
        "traffic",
        "silver/dim_camera",
    )
    assert _parse_s3("postgres://traffic/mart") is None
    assert _parse_s3("s3://onlybucket") is None
    assert _parse_s3("local/path") is None


def test_check_storage_with_fake(fake_s3, monkeypatch):
    fake_s3.store["traffic"] = {
        "silver/x/_delta_log/00.json": b"{}",
        "bronze/batch/registry/a.json": b"{}",
    }
    monkeypatch.setattr(governance, "s3_client", lambda _settings: fake_s3)
    catalog = {
        "datasets": [
            {
                "name": "silver_x",
                "layer": "silver",
                "path": "s3://traffic/silver/x",
                "status": "active",
            },
            {
                "name": "bronze_x",
                "layer": "bronze",
                "path": "s3://traffic/bronze/batch/registry",
                "status": "active",
            },
            {
                "name": "missing",
                "layer": "silver",
                "path": "s3://traffic/silver/missing",
                "status": "active",
            },
            {
                "name": "planned",
                "layer": "silver",
                "path": "s3://traffic/silver/planned",
                "status": "planned",
            },
        ]
    }
    problems = check_storage(catalog, None)
    assert len(problems) == 1
    assert "missing" in problems[0]


def test_governance_main_json(capsys):
    assert main(["--json"]) == 0
    output = capsys.readouterr().out
    assert '"active": 23' in output
    assert '"planned": 0' in output


def test_governance_detects_bad_layer():
    catalog = {
        "datasets": [
            {
                "name": "x",
                "layer": "unknown",
                "path": "s3://traffic/x",
                "format": "delta",
                "grain": "x",
                "refresh": "manual",
                "retention_days": 1,
                "classification": "internal",
                "owner": "kayla",
                "status": "active",
            }
        ]
    }
    errors = validate_catalog(catalog)
    assert any("layer tidak dikenal" in error for error in errors)


def test_checks_main_skips_everything(capsys):
    assert checks.main(["--skip-kafka", "--skip-minio", "--skip-postgres"]) == 0
    assert "Ringkasan:" in capsys.readouterr().out
