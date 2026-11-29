"""Fetch the pinned ECB series and upload them into the landing volume.

Runs locally, so it does not depend on outbound access from serverless compute.

Usage:
    uv run python -m credit_risk.ingestion.ecb --catalog <catalog>
"""

import argparse
import csv
import io
from datetime import date

from credit_risk.common.config import (
    ECB_API_URL,
    ECB_SERIES,
    ECB_START_PERIOD,
    ecb_landing_dir,
)
from credit_risk.common.schemas import ECB_SCHEMA_HINTS

_TIMEOUT_SECONDS = 60


def series_url(series: str, start_period: str = ECB_START_PERIOD) -> str:
    spec = ECB_SERIES[series]
    return f"{ECB_API_URL}/{spec.flow}/{spec.key}?format=csvdata&startPeriod={start_period}"


def plan_landing(catalog: str, fetch_date: date) -> dict[str, str]:
    """Volume path per series. The ECB revises history, so every fetch is a new dated file."""
    return {
        series: f"{ecb_landing_dir(catalog, series)}{series}_{fetch_date:%Y%m%d}.csv"
        for series in ECB_SERIES
    }


def validate_csv(series: str, body: bytes) -> None:
    """The API answers an empty selection with HTTP 200 and an empty body, so check the content."""
    rows = csv.reader(io.StringIO(body.decode("utf-8")))
    header = next(rows, [])
    missing = [column for column in ECB_SCHEMA_HINTS if column not in header]
    if missing:
        raise ValueError(f"ECB series {series}: response lacks columns {', '.join(missing)}")
    if next(rows, None) is None:
        raise ValueError(f"ECB series {series}: response has no observations")


def fetch(series: str) -> bytes:
    # Ships with databricks-sdk and brings its own CA bundle: urllib relies on the system
    # certificates, which a python.org build on macOS does not have.
    import requests

    response = requests.get(series_url(series), timeout=_TIMEOUT_SECONDS)
    response.raise_for_status()
    validate_csv(series, response.content)
    return response.content


def upload(plan: dict[str, str], profile: str | None = None) -> None:
    """Fetch and upload. A landed file is never overwritten: another size is an error."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.errors import NotFound

    client = WorkspaceClient(profile=profile)
    for series, volume_path in plan.items():
        body = fetch(series)
        try:
            remote_size = client.files.get_metadata(volume_path).content_length
        except NotFound:
            remote_size = None
        if remote_size == len(body):
            print(f"skip    {volume_path} (already landed)")
            continue
        if remote_size is not None:
            raise RuntimeError(
                f"{volume_path} exists with size {remote_size}, fetched {len(body)} bytes"
            )
        print(f"upload  {series} -> {volume_path} ({len(body) / 1e3:.0f} kB)")
        client.files.upload(volume_path, io.BytesIO(body), overwrite=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--profile", default=None, help="Profile in ~/.databrickscfg")
    args = parser.parse_args()
    upload(plan_landing(args.catalog, date.today()), profile=args.profile)


if __name__ == "__main__":
    main()
