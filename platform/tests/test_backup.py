from traffic_platform.backup import manifest_totals, sha256_bytes


def test_sha256_bytes():
    assert sha256_bytes(b"abc") == (
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )
    assert sha256_bytes(b"") == (
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    )


def test_manifest_totals():
    objects = [
        {"key": "a", "size": 10},
        {"key": "b", "size": 32},
    ]
    assert manifest_totals(objects) == (2, 42)
    assert manifest_totals([]) == (0, 0)
