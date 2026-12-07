import json
from datetime import datetime, timezone

import boto3
import pytest
from moto import mock_aws

from ingestion.resolve_cadet_artefacts import (
    ArtefactResolutionError,
    main,
    pin_recipe,
    resolve_artefacts,
)

BUCKET = "test-bucket"
ROOT = f"s3://{BUCKET}/prod/run_artefacts/deploy-docs"
LATEST = f"{ROOT}/latest/target"
NOW = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)

FULL_CATALOG = json.dumps({"nodes": {"model.a": {}}, "sources": {}})
EMPTY_CATALOG = json.dumps({"nodes": {}, "sources": {}})


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="eu-west-1")
        client.create_bucket(
            Bucket=BUCKET,
            CreateBucketConfiguration={"LocationConstraint": "eu-west-1"},
        )
        yield client


def put_run(s3, run_time, catalog=None, manifest=True, database_metadata=True):
    prefix = f"prod/run_artefacts/deploy-docs/run_time={run_time}/target"
    if manifest:
        s3.put_object(Bucket=BUCKET, Key=f"{prefix}/manifest.json", Body=b"{}")
    if database_metadata:
        s3.put_object(Bucket=BUCKET, Key=f"{prefix}/database_metadata.json", Body=b"{}")
    if catalog is not None:
        s3.put_object(Bucket=BUCKET, Key=f"{prefix}/catalog.json", Body=catalog)
    return f"s3://{BUCKET}/{prefix}"


def test_uses_newest_run_when_it_has_full_catalog(s3):
    put_run(s3, "2026-11-27T07:20:00", catalog=FULL_CATALOG)
    newest = put_run(s3, "2026-11-30T07:20:00", catalog=FULL_CATALOG)

    resolved = resolve_artefacts(s3, LATEST, now=NOW)

    assert resolved.target_location == newest
    assert resolved.catalog_uri == f"{newest}/catalog.json"


def test_falls_back_to_older_full_catalog_when_newest_is_empty(s3):
    full = put_run(s3, "2026-11-27T07:20:00", catalog=FULL_CATALOG)
    put_run(s3, "2026-11-30T07:00:00", catalog=EMPTY_CATALOG)
    newest = put_run(s3, "2026-12-01T07:00:00")  # catalog removed / missing

    resolved = resolve_artefacts(s3, LATEST, now=NOW)

    assert resolved.target_location == newest
    assert resolved.catalog_uri == f"{full}/catalog.json"
    assert resolved.catalog_run_time == datetime(
        2026, 11, 27, 7, 20, tzinfo=timezone.utc
    )


def test_skips_runs_missing_manifest(s3):
    complete = put_run(s3, "2026-11-30T07:00:00", catalog=FULL_CATALOG)
    put_run(s3, "2026-12-01T07:00:00", manifest=False)

    resolved = resolve_artefacts(s3, LATEST, now=NOW)

    assert resolved.target_location == complete


def test_refuses_catalog_older_than_max_age(s3):
    put_run(s3, "2026-10-01T07:00:00", catalog=FULL_CATALOG)
    put_run(s3, "2026-12-01T07:00:00", catalog=EMPTY_CATALOG)

    with pytest.raises(ArtefactResolutionError, match="last 31 days"):
        resolve_artefacts(s3, LATEST, now=NOW)


def test_refuses_when_no_catalog_has_entries(s3):
    put_run(s3, "2026-12-01T07:00:00", catalog=EMPTY_CATALOG)

    with pytest.raises(ArtefactResolutionError):
        resolve_artefacts(s3, LATEST, now=NOW)


def test_falls_back_to_latest_when_no_run_time_folders(s3):
    s3.put_object(
        Bucket=BUCKET,
        Key="prod/run_artefacts/deploy-docs/latest/target/catalog.json",
        Body=FULL_CATALOG,
    )

    resolved = resolve_artefacts(s3, LATEST, now=NOW)

    assert resolved.target_location == LATEST
    assert resolved.catalog_uri == f"{LATEST}/catalog.json"


def test_rejects_location_not_ending_in_latest_target(s3):
    with pytest.raises(ValueError):
        resolve_artefacts(s3, f"{ROOT}/somewhere/else", now=NOW)


def test_pin_recipe_rewrites_all_latest_references(s3, tmp_path):
    full = put_run(s3, "2026-11-27T07:20:00", catalog=FULL_CATALOG)
    newest = put_run(s3, "2026-12-01T07:00:00", catalog=EMPTY_CATALOG)
    recipe = tmp_path / "recipe.yaml"
    recipe.write_text(
        "source:\n"
        "  config:\n"
        f'    manifest_path: "{LATEST}/manifest.json"\n'
        f'    catalog_path: "{LATEST}/catalog.json"\n'
        f'    run_results_paths: ["{LATEST}/run_results.json"]\n'
        "transformers:\n"
        "  - config:\n"
        f'      manifest_s3_uri: "{LATEST}/manifest.json"\n'
    )

    pin_recipe(str(recipe), LATEST, resolve_artefacts(s3, LATEST, now=NOW))

    text = recipe.read_text()
    assert "/latest/" not in text
    assert f'catalog_path: "{full}/catalog.json"' in text
    assert f'manifest_path: "{newest}/manifest.json"' in text
    assert f'manifest_s3_uri: "{newest}/manifest.json"' in text
    assert f'"{newest}/run_results.json"' in text


def test_main_fails_and_leaves_recipe_untouched_without_catalog(
    s3, tmp_path, monkeypatch, capsys
):
    put_run(s3, "2026-12-01T07:00:00", catalog=EMPTY_CATALOG)
    recipe = tmp_path / "recipe.yaml"
    original = f'catalog_path: "{LATEST}/catalog.json"\n'
    recipe.write_text(original)
    monkeypatch.setattr(
        "ingestion.resolve_cadet_artefacts.boto3.client", lambda *_: s3
    )
    monkeypatch.delenv("GITHUB_ENV", raising=False)

    assert main(["--latest-location", LATEST, "--recipe", str(recipe)]) == 1
    assert recipe.read_text() == original
    assert "::error" in capsys.readouterr().out


def test_main_sets_github_env_and_warns_on_stale_catalog(
    s3, tmp_path, monkeypatch, capsys
):
    put_run(s3, "2026-11-27T07:20:00", catalog=FULL_CATALOG)
    newest = put_run(s3, "2026-12-01T07:00:00", catalog=EMPTY_CATALOG)
    recipe = tmp_path / "recipe.yaml"
    recipe.write_text(f'catalog_path: "{LATEST}/catalog.json"\n')
    github_env = tmp_path / "github_env"
    monkeypatch.setenv("GITHUB_ENV", str(github_env))
    monkeypatch.setattr(
        "ingestion.resolve_cadet_artefacts.boto3.client", lambda *_: s3
    )

    assert main(["--latest-location", LATEST, "--recipe", str(recipe)]) == 0
    assert github_env.read_text() == f"CADET_TARGET_LOCATION={newest}\n"
    assert "::warning title=Using older CaDeT catalog::" in capsys.readouterr().out
