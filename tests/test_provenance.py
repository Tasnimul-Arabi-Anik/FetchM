"""Tests for the run provenance record.

Run with ``pytest tests/test_provenance.py`` from the repository root, or
directly with ``python tests/test_provenance.py``.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fetchm.provenance import (  # noqa: E402
    CHECKSUM_NAME,
    build_run_manifest,
    record_run,
    sha256_file,
    write_checksums,
)


def make_args():
    return argparse.Namespace(
        input="in.tsv",
        ani=["all"],
        checkm=None,
        workers=None,
        sleep=None,
        resume_metadata=False,
        seq=False,
        bias_min_assemblies=50,
        api_key="SECRET-KEY-VALUE",
        email="someone@example.com",
    )


def build_tree(root):
    """An output tree shaped like a real run."""
    metadata = os.path.join(root, "metadata_output")
    figures = os.path.join(root, "figures")
    sequence = os.path.join(root, "sequence")
    for path in (metadata, figures, sequence):
        os.makedirs(path, exist_ok=True)
    with open(os.path.join(metadata, "ncbi_clean.csv"), "w") as handle:
        handle.write("Assembly Accession\nGCF_000001\n")
    with open(os.path.join(figures, "plot.png"), "wb") as handle:
        handle.write(b"\x89PNG fake")
    with open(os.path.join(root, "fetchm_metadata_cache.sqlite3"), "wb") as handle:
        handle.write(b"cache bytes")
    with open(os.path.join(sequence, "genome.fna"), "w") as handle:
        handle.write(">contig\nACGT\n")
    return metadata


def test_sha256_matches_sha256sum():
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "f.txt")
        with open(path, "w") as handle:
            handle.write("hello provenance\n")
        expected = subprocess.run(
            ["sha256sum", path], capture_output=True, text=True, check=True
        ).stdout.split()[0]
        assert sha256_file(path) == expected


def test_checksums_exclude_sequences_and_cache():
    with tempfile.TemporaryDirectory() as root:
        metadata = build_tree(root)
        checksum_path = os.path.join(metadata, "provenance", CHECKSUM_NAME)
        count = write_checksums(root, checksum_path)
        listed = [line.split("  ", 1)[1] for line in open(checksum_path).read().splitlines()]
        assert count == len(listed)
        assert "metadata_output/ncbi_clean.csv" in listed
        assert "figures/plot.png" in listed
        assert not any(name.startswith("sequence/") for name in listed)
        assert "fetchm_metadata_cache.sqlite3" not in listed
        assert all(CHECKSUM_NAME not in name for name in listed)


def test_checksum_file_verifies_with_sha256sum():
    with tempfile.TemporaryDirectory() as root:
        metadata = build_tree(root)
        checksum_path = os.path.join(metadata, "provenance", CHECKSUM_NAME)
        write_checksums(root, checksum_path)
        result = subprocess.run(
            ["sha256sum", "-c", os.path.relpath(checksum_path, root)],
            cwd=root,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr


def test_manifest_never_records_credentials():
    manifest = build_run_manifest(
        organism_name="Testus fakeus",
        input_path="/nonexistent/in.tsv",
        output_root="/tmp",
        mode="metadata",
        args=make_args(),
        api_key_count=2,
        email_supplied=True,
        effective_sleep=0.34,
        effective_workers=3,
        total_input_rows=25,
        processed_rows=25,
        unique_assemblies=25,
        runtime_seconds=12.0,
    )
    blob = json.dumps(manifest)
    assert "SECRET-KEY-VALUE" not in blob
    assert "someone@example.com" not in blob
    assert manifest["credentials"]["ncbi_api_keys_supplied"] == 2
    assert manifest["credentials"]["email_supplied"] is True
    # api_key and email must not leak through the settings capture either.
    assert "api_key" not in manifest["settings"]
    assert "email" not in manifest["settings"]


def test_manifest_handles_unreadable_input():
    manifest = build_run_manifest(
        organism_name="T", input_path="/nonexistent/in.tsv", output_root="/tmp",
        mode="metadata", args=make_args(), api_key_count=0, email_supplied=False,
        effective_sleep=0.34, effective_workers=3, total_input_rows=1,
        processed_rows=1, unique_assemblies=1, runtime_seconds=1.0,
    )
    assert manifest["input"]["sha256"] == "not available"
    assert "note" in manifest["input"]


def test_fetch_outcome_counts_statuses():
    df = pd.DataFrame({"Metadata Fetch Status": ["ok", "ok", "failed"]})
    manifest = build_run_manifest(
        organism_name="T", input_path="/nonexistent", output_root="/tmp",
        mode="metadata", args=make_args(), api_key_count=0, email_supplied=False,
        effective_sleep=0.34, effective_workers=3, total_input_rows=3,
        processed_rows=3, unique_assemblies=3, runtime_seconds=1.0,
        fetch_status_df=df,
    )
    assert manifest["ncbi"]["fetch_outcome"]["by_status"] == {"ok": 2, "failed": 1}


def test_record_run_writes_both_artefacts_and_covers_the_manifest():
    with tempfile.TemporaryDirectory() as root:
        metadata = build_tree(root)
        result = record_run(
            organism_folder=root,
            metadata_folder=metadata,
            organism_name="T",
            input_path="/nonexistent",
            mode="metadata",
            args=make_args(),
            api_key_count=0,
            email_supplied=False,
            effective_sleep=0.34,
            effective_workers=3,
            total_input_rows=1,
            processed_rows=1,
            unique_assemblies=1,
            runtime_seconds=1.0,
        )
        assert os.path.exists(result["run_manifest"])
        listed = open(result["checksums"]).read()
        # The manifest is written before checksums, so it must be covered.
        assert "metadata_output/provenance/run_manifest.json" in listed


def test_record_run_never_raises():
    # An impossible destination must not take down a completed run.
    assert record_run(
        organism_folder="/nonexistent/root",
        metadata_folder="/proc/cannot/write/here",
        organism_name="T",
        input_path="/nonexistent",
        mode="metadata",
        args=make_args(),
        api_key_count=0,
        email_supplied=False,
        effective_sleep=0.34,
        effective_workers=3,
        total_input_rows=1,
        processed_rows=1,
        unique_assemblies=1,
        runtime_seconds=1.0,
    ) == {}


if __name__ == "__main__":
    failures = 0
    for name, func in sorted(globals().items()):
        if name.startswith("test_") and callable(func):
            try:
                func()
                print(f"PASS {name}")
            except AssertionError as exc:
                failures += 1
                print(f"FAIL {name}: {exc}")
    print(f"\n{failures} failure(s)")
    sys.exit(1 if failures else 0)
