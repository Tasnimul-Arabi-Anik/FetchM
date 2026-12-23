"""Provenance records for a FetchM run.

Ported in spirit from the FetchM web app's snapshot provenance, adapted to a
single standalone run. The point is that someone rerunning an analysis in two
years can tell whether a difference came from NCBI changing underneath them or
from something in the tool.

Two artefacts are written into ``metadata_output/provenance/``:

``run_manifest.json``
    What produced this dataset: FetchM version and git commit, Python and
    package versions, the input file and its checksum, the filters and
    settings used, the NCBI endpoints called, fetch outcome counts, and row
    and assembly totals.
``checksums.sha256``
    A SHA-256 for every analysis output, in the standard ``sha256sum`` format,
    so the directory can be verified with ``sha256sum -c checksums.sha256``.

Credentials are never recorded. The manifest notes whether an API key and an
email were supplied, not their values.

Downloaded genome sequences are not checksummed. They are large, and each is
already identified by the NCBI accession recorded in ncbi_clean.csv, which is
itself checksummed.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import platform
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import pandas as pd

PROVENANCE_DIRNAME = "provenance"
RUN_MANIFEST_NAME = "run_manifest.json"
CHECKSUM_NAME = "checksums.sha256"

# Excluded from checksums: a resumable cache whose contents depend on run
# history rather than on the analysis, and the checksum file itself.
CHECKSUM_SKIP_NAMES = {CHECKSUM_NAME, "fetchm_metadata_cache.sqlite3"}
CHECKSUM_SKIP_DIRS = {"sequence", "__pycache__"}

TRACKED_PACKAGES = (
    "pandas",
    "requests",
    "plotly",
    "kaleido",
    "matplotlib",
    "seaborn",
    "scipy",
    "xmltodict",
    "tqdm",
    "python-docx",
)

# Settings safe to record. Credentials are deliberately absent.
TRACKED_ARGUMENTS = (
    "ani",
    "checkm",
    "workers",
    "sleep",
    "resume_metadata",
    "seq",
    "bias_min_assemblies",
    "host",
    "year",
    "country",
    "cont",
    "subcont",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def iso_minus_seconds(seconds: float) -> str:
    """Wall-clock time ``seconds`` ago, used to bound when the run fetched."""
    try:
        return (datetime.now(timezone.utc) - timedelta(seconds=float(seconds))).isoformat()
    except Exception:  # pragma: no cover - defensive only
        return "not recorded"


def sha256_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _package_version(name: str) -> str:
    try:
        from importlib.metadata import PackageNotFoundError, version

        try:
            return version(name)
        except PackageNotFoundError:
            return "not installed"
    except Exception:  # pragma: no cover - defensive only
        return "not available"


def package_versions() -> Dict[str, str]:
    return {name: _package_version(name) for name in TRACKED_PACKAGES}


def fetchm_version() -> str:
    try:
        from fetchm import __version__

        return str(__version__)
    except Exception:  # pragma: no cover - defensive only
        return "not available"


def git_commit() -> str:
    """Short commit of the checkout this module is running from, if any."""
    repo_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    try:
        result = subprocess.run(
            ["git", "-C", repo_dir, "rev-parse", "--short", "HEAD"],
            check=False,
            capture_output=True,
            text=True,
            timeout=8,
        )
    except Exception:
        return "not available"
    commit = (result.stdout or "").strip()
    if not commit:
        return "not available"
    dirty = subprocess.run(
        ["git", "-C", repo_dir, "status", "--porcelain", "--untracked-files=no"],
        check=False,
        capture_output=True,
        text=True,
        timeout=8,
    )
    return f"{commit}-dirty" if (dirty.stdout or "").strip() else commit


def fetch_outcome_counts(df: Optional[pd.DataFrame]) -> Dict[str, Any]:
    if df is None or "Metadata Fetch Status" not in getattr(df, "columns", []):
        return {"recorded": False}
    counts = df["Metadata Fetch Status"].value_counts(dropna=False)
    return {
        "recorded": True,
        "rows": int(len(df)),
        "by_status": {str(key): int(value) for key, value in counts.items()},
    }


def recorded_arguments(args: Any) -> Dict[str, Any]:
    recorded: Dict[str, Any] = {}
    for name in TRACKED_ARGUMENTS:
        if hasattr(args, name):
            value = getattr(args, name)
            recorded[name] = list(value) if isinstance(value, (list, tuple)) else value
    return recorded


def build_run_manifest(
    *,
    organism_name: str,
    input_path: str,
    output_root: str,
    mode: str,
    args: Any,
    api_key_count: int,
    email_supplied: bool,
    effective_sleep: float,
    effective_workers: int,
    total_input_rows: int,
    processed_rows: int,
    unique_assemblies: Optional[int],
    runtime_seconds: float,
    filter_summary: Optional[Dict[str, Any]] = None,
    fetch_status_df: Optional[pd.DataFrame] = None,
    ncbi_endpoints: Optional[List[str]] = None,
) -> Dict[str, Any]:
    input_record: Dict[str, Any] = {"filename": os.path.basename(input_path)}
    try:
        input_record["sha256"] = sha256_file(input_path)
        input_record["bytes"] = os.path.getsize(input_path)
    except OSError as exc:
        input_record["sha256"] = "not available"
        input_record["note"] = f"Input could not be read for checksumming: {exc}"

    return {
        "manifest_version": 1,
        "generated_at_utc": utc_now(),
        "organism_name": organism_name,
        "mode": mode,
        "runtime_seconds": round(float(runtime_seconds), 2),
        "software": {
            "fetchm_version": fetchm_version(),
            "fetchm_git_commit": git_commit(),
            "python_version": sys.version.split()[0],
            "platform": platform.platform(),
            "packages": package_versions(),
        },
        "input": input_record,
        "settings": recorded_arguments(args),
        "credentials": {
            "ncbi_api_keys_supplied": int(api_key_count),
            "email_supplied": bool(email_supplied),
            "note": "Credential values are never recorded in provenance.",
        },
        "ncbi": {
            "endpoints": ncbi_endpoints or [],
            "fetch_window_start_utc": iso_minus_seconds(runtime_seconds),
            "fetch_window_end_utc": utc_now(),
            "effective_request_interval_seconds": round(float(effective_sleep), 3),
            "workers": int(effective_workers),
            "fetch_outcome": fetch_outcome_counts(fetch_status_df),
            "note": (
                "NCBI BioSample records are mutable and carry no snapshot identifier. "
                "The fetch timestamp above is the only available reference point; "
                "re-running later may return different metadata for the same accessions."
            ),
        },
        "dataset": {
            "input_rows": int(total_input_rows),
            "processed_rows": int(processed_rows),
            "unique_assemblies": int(unique_assemblies) if unique_assemblies is not None else None,
            "filter_summary": filter_summary or {},
        },
        "checksums": {
            "file": f"{PROVENANCE_DIRNAME}/{CHECKSUM_NAME}",
            "algorithm": "sha256",
            "paths_relative_to": "the organism output folder (the parent of metadata_output)",
            "verify_with": (
                "cd <organism output folder> && "
                f"sha256sum -c metadata_output/{PROVENANCE_DIRNAME}/{CHECKSUM_NAME}"
            ),
            "excludes": sorted(CHECKSUM_SKIP_DIRS | {"fetchm_metadata_cache.sqlite3"}),
            "note": (
                "Downloaded sequences are excluded; they are large and already identified "
                "by their NCBI accessions."
            ),
        },
    }


def write_checksums(base_dir: str, checksum_path: str) -> int:
    """Write sha256sum-format lines for every file under base_dir."""
    entries: List[str] = []
    for root, dirnames, filenames in os.walk(base_dir):
        dirnames[:] = [d for d in dirnames if d not in CHECKSUM_SKIP_DIRS]
        for filename in sorted(filenames):
            if filename in CHECKSUM_SKIP_NAMES:
                continue
            absolute = os.path.join(root, filename)
            if not os.path.isfile(absolute):
                continue
            relative = os.path.relpath(absolute, base_dir).replace(os.sep, "/")
            try:
                entries.append(f"{sha256_file(absolute)}  {relative}")
            except OSError as exc:
                logging.warning("Could not checksum %s: %s", relative, exc)
    entries.sort(key=lambda line: line.split("  ", 1)[1])
    os.makedirs(os.path.dirname(checksum_path), exist_ok=True)
    with open(checksum_path, "w", encoding="utf-8") as handle:
        handle.write("\n".join(entries) + ("\n" if entries else ""))
    return len(entries)


def write_provenance(
    *,
    organism_folder: str,
    metadata_folder: str,
    manifest: Dict[str, Any],
) -> Dict[str, Any]:
    """Write the manifest and checksums. Returns a small summary."""
    provenance_dir = os.path.join(metadata_folder, PROVENANCE_DIRNAME)
    os.makedirs(provenance_dir, exist_ok=True)

    manifest_path = os.path.join(provenance_dir, RUN_MANIFEST_NAME)
    with open(manifest_path, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=2, sort_keys=False, default=str)
        handle.write("\n")

    # Checksums are written last so the manifest itself is covered.
    checksum_path = os.path.join(provenance_dir, CHECKSUM_NAME)
    file_count = write_checksums(organism_folder, checksum_path)

    logging.info("Run manifest saved to %s", manifest_path)
    logging.info("Checksums for %s file(s) saved to %s", file_count, checksum_path)
    return {
        "run_manifest": manifest_path,
        "checksums": checksum_path,
        "files_checksummed": file_count,
    }


def record_run(*, organism_folder: str, metadata_folder: str, **manifest_kwargs: Any) -> Dict[str, Any]:
    """Build the manifest and write both provenance artefacts.

    Never raises: provenance is a record of the run, not part of it, so a
    failure here must not discard an otherwise complete result.
    """
    try:
        manifest = build_run_manifest(output_root=organism_folder, **manifest_kwargs)
        return write_provenance(
            organism_folder=organism_folder,
            metadata_folder=metadata_folder,
            manifest=manifest,
        )
    except Exception as exc:  # pragma: no cover - defensive only
        logging.warning("Provenance could not be recorded: %s", exc)
        return {}
