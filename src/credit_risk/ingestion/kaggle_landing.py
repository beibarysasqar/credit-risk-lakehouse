"""Upload locally downloaded Home Credit CSV files into the landing volume.

Usage:
    uv run python -m credit_risk.ingestion.kaggle_landing --source-dir <dir> --catalog <catalog>
"""

import argparse
from pathlib import Path

from credit_risk.common.config import HOME_CREDIT_TABLES, landing_dir


def plan_landing(source_dir: Path, catalog: str) -> list[tuple[Path, str]]:
    """Return (local file, volume path) pairs. Nothing is landed if any file is missing."""
    plan = []
    missing = []
    for entity, file_name in HOME_CREDIT_TABLES.items():
        local_path = source_dir / file_name
        if not local_path.is_file():
            missing.append(file_name)
        plan.append((local_path, landing_dir(catalog, entity) + file_name))
    if missing:
        raise FileNotFoundError(f"Missing in {source_dir}: {', '.join(missing)}")
    return plan


def upload(plan: list[tuple[Path, str]], profile: str | None = None) -> None:
    """Upload the files. A landed file is never overwritten: another size is an error."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.errors import NotFound

    client = WorkspaceClient(profile=profile)
    for local_path, volume_path in plan:
        local_size = local_path.stat().st_size
        try:
            remote_size = client.files.get_metadata(volume_path).content_length
        except NotFound:
            remote_size = None
        if remote_size == local_size:
            print(f"skip    {volume_path} (already landed)")
            continue
        if remote_size is not None:
            raise RuntimeError(
                f"{volume_path} exists with size {remote_size}, local file has {local_size}"
            )
        print(f"upload  {local_path.name} -> {volume_path} ({local_size / 1e6:.0f} MB)")
        with local_path.open("rb") as contents:
            client.files.upload(volume_path, contents, overwrite=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source-dir", type=Path, required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--profile", default=None, help="Profile in ~/.databrickscfg")
    args = parser.parse_args()
    upload(plan_landing(args.source_dir, args.catalog), profile=args.profile)


if __name__ == "__main__":
    main()
