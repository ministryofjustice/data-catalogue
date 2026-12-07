"""
Pin a CaDeT ingestion recipe to immutable dbt artefacts in S3.

CaDeT docs workflows export their dbt `target/` folder twice: to a timestamped
`<root>/run_time=<ts>/target/` folder, and to `<root>/latest/target/`. The `latest`
folder is emptied and rewritten on every export, and on some days (e.g. when dbt runs
with `--empty-catalog`, or the docs build fails) it is left without a `catalog.json`.

Reading from `latest` therefore races with upstream exports and fails whenever a
catalog is missing. This script instead:

- picks the newest `run_time=` folder that contains a manifest (and the other files
  we need), and
- picks the newest `run_time=` folder whose `catalog.json` actually contains nodes,
  within a maximum age, so an older full catalog is used rather than none.

It then rewrites the recipe so every `<root>/latest/target/` reference points at
those folders, and prints the resolved target folder so the workflow can reuse it.

If the `run_time=` folders can't be listed (e.g. the role lacks permission), it falls
back to `latest/target/` as before, but still refuses to run without a usable catalog:
ingesting without one would overwrite column schemas in DataHub (write_semantics
OVERRIDE) with incomplete ones from the manifest.
"""

import argparse
import json
import logging
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger(__name__)

LATEST_SUFFIX = "/latest/target"
RUN_TIME_PREFIX = "run_time="
RUN_TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
REQUIRED_FILES = ("manifest.json", "database_metadata.json")
DEFAULT_MAX_CATALOG_AGE_DAYS = 31


class ArtefactResolutionError(Exception):
    pass


@dataclass
class ResolvedArtefacts:
    target_location: str
    catalog_uri: str
    catalog_run_time: Optional[datetime]


def split_s3_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith("s3://"):
        raise ValueError(f"Not an S3 URI: {uri}")
    bucket, _, key = uri[len("s3://") :].partition("/")
    return bucket, key


def root_from_latest_location(latest_location: str) -> str:
    latest_location = latest_location.rstrip("/")
    if not latest_location.endswith(LATEST_SUFFIX):
        raise ValueError(
            f"Expected an S3 location ending in '{LATEST_SUFFIX}', got {latest_location}"
        )
    return latest_location[: -len(LATEST_SUFFIX)]


def parse_run_time(folder_name: str) -> Optional[datetime]:
    try:
        return datetime.strptime(
            folder_name[len(RUN_TIME_PREFIX) :], RUN_TIME_FORMAT
        ).replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def list_run_time_folders(s3_client, root: str) -> list[tuple[datetime, str]]:
    """Return (run_time, target folder URI) for each run, newest first."""
    bucket, prefix = split_s3_uri(root.rstrip("/") + "/")
    folders = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket=bucket, Prefix=prefix + RUN_TIME_PREFIX, Delimiter="/"
    ):
        for common_prefix in page.get("CommonPrefixes", []):
            folder_name = common_prefix["Prefix"][len(prefix) :].rstrip("/")
            run_time = parse_run_time(folder_name)
            if run_time is None:
                logger.warning("Ignoring unexpected folder %s", folder_name)
                continue
            folders.append((run_time, f"s3://{bucket}/{prefix}{folder_name}/target"))
    return sorted(folders, reverse=True)


def object_exists(s3_client, uri: str) -> bool:
    bucket, key = split_s3_uri(uri)
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def catalog_has_entries(s3_client, uri: str) -> bool:
    """True if the catalog exists and describes at least one node or source.

    `dbt docs generate --empty-catalog` writes a catalog with no nodes or sources.
    """
    bucket, key = split_s3_uri(uri)
    try:
        body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise
    try:
        catalog = json.loads(body)
    except json.JSONDecodeError:
        logger.warning("Ignoring unparseable catalog %s", uri)
        return False
    return bool(catalog.get("nodes")) or bool(catalog.get("sources"))


def resolve_artefacts(
    s3_client,
    latest_location: str,
    max_catalog_age_days: int = DEFAULT_MAX_CATALOG_AGE_DAYS,
    now: Optional[datetime] = None,
) -> ResolvedArtefacts:
    now = now or datetime.now(timezone.utc)
    root = root_from_latest_location(latest_location)
    latest_location = latest_location.rstrip("/")

    try:
        folders = list_run_time_folders(s3_client, root)
    except ClientError as e:
        logger.warning(
            "Could not list run_time folders under %s (%s); falling back to latest",
            root,
            e.response["Error"]["Code"],
        )
        folders = []

    if not folders:
        logger.warning("No run_time folders found under %s; using latest", root)
        catalog_uri = f"{latest_location}/catalog.json"
        if not catalog_has_entries(s3_client, catalog_uri):
            raise ArtefactResolutionError(
                f"No usable catalog.json at {catalog_uri}, and no run_time folders "
                "to fall back to. Refusing to ingest without a catalog."
            )
        return ResolvedArtefacts(latest_location, catalog_uri, None)

    target_location = next(
        (
            target
            for _, target in folders
            if all(object_exists(s3_client, f"{target}/{f}") for f in REQUIRED_FILES)
        ),
        None,
    )
    if target_location is None:
        raise ArtefactResolutionError(
            f"No run_time folder under {root} contains all of {REQUIRED_FILES}"
        )

    oldest_allowed = now - timedelta(days=max_catalog_age_days)
    for run_time, target in folders:
        if run_time < oldest_allowed:
            break
        catalog_uri = f"{target}/catalog.json"
        if catalog_has_entries(s3_client, catalog_uri):
            return ResolvedArtefacts(target_location, catalog_uri, run_time)

    raise ArtefactResolutionError(
        f"No catalog.json with entries under {root} in the last "
        f"{max_catalog_age_days} days. Refusing to ingest without a catalog."
    )


def pin_recipe(recipe_path: str, latest_location: str, resolved: ResolvedArtefacts):
    """Rewrite references to latest/target in the recipe to the resolved folders."""
    latest_location = latest_location.rstrip("/")
    with open(recipe_path) as f:
        recipe = f.read()

    latest_catalog = f"{latest_location}/catalog.json"
    if latest_catalog not in recipe:
        raise ArtefactResolutionError(
            f"{recipe_path} does not reference {latest_catalog}; "
            "check S3_TARGET_LOCATION matches the recipe"
        )
    recipe = recipe.replace(latest_catalog, resolved.catalog_uri)
    recipe = recipe.replace(f"{latest_location}/", f"{resolved.target_location}/")

    with open(recipe_path, "w") as f:
        f.write(recipe)


def write_github_outputs(resolved: ResolvedArtefacts, now: datetime):
    """Expose results to later workflow steps and flag stale catalogs."""
    github_env = os.environ.get("GITHUB_ENV")
    if github_env:
        with open(github_env, "a") as f:
            print(f"CADET_TARGET_LOCATION={resolved.target_location}", file=f)

    catalog_dir = resolved.catalog_uri.rsplit("/", 1)[0]
    if catalog_dir != resolved.target_location and resolved.catalog_run_time:
        age_days = (now - resolved.catalog_run_time).days
        # GitHub annotation so a stale catalog is visible on the run summary.
        print(
            "::warning title=Using older CaDeT catalog::"
            f"Latest docs run has no usable catalog.json; using one from "
            f"{resolved.catalog_run_time:%Y-%m-%d %H:%M} UTC ({age_days} days old). "
            "Column schemas for new or changed tables may be out of date."
        )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--latest-location",
        required=True,
        help="S3 location of the latest dbt target folder, ending in /latest/target",
    )
    parser.add_argument("--recipe", required=True, help="Recipe file to rewrite")
    parser.add_argument(
        "--max-catalog-age-days",
        type=int,
        default=DEFAULT_MAX_CATALOG_AGE_DAYS,
    )
    args = parser.parse_args(argv)

    now = datetime.now(timezone.utc)
    s3_client = boto3.client("s3")
    try:
        resolved = resolve_artefacts(
            s3_client, args.latest_location, args.max_catalog_age_days, now
        )
    except ArtefactResolutionError as e:
        print(f"::error title=CaDeT artefacts unavailable::{e}")
        return 1

    pin_recipe(args.recipe, args.latest_location, resolved)
    logger.info("Using manifest from %s", resolved.target_location)
    logger.info("Using catalog %s", resolved.catalog_uri)
    write_github_outputs(resolved, now)
    return 0


if __name__ == "__main__":
    sys.exit(main())
