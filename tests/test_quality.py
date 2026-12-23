"""Tests for the dataset-level metadata quality analytics.

Run with ``pytest tests/test_quality.py`` from the repository root, or
directly with ``python tests/test_quality.py``.
"""

import os
import sys
import tempfile

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fetchm.quality import (  # noqa: E402
    generate_quality_analytics,
    percent,
    quality_grade,
    readiness_tier,
    severity_from_share,
    value_present,
)


def build_frame(rows=120, dominant=70):
    """A frame where ``dominant`` rows share one BioProject, country, host and year."""
    records = []
    for index in range(rows):
        is_dominant = index < dominant
        records.append(
            {
                "Assembly BioProject Accession": "PRJNA111" if is_dominant else f"PRJNA{200 + index}",
                "Country": "China" if is_dominant else ("Germany" if index % 2 else "unknown"),
                "Host": "Homo sapiens" if is_dominant else "unknown",
                "Isolation Source": "blood" if index < 40 else "unknown",
                "Collection Date": "2019" if is_dominant else "unknown",
                "CheckM completeness": 98.5,
                "ANI Check status": "OK",
            }
        )
    return pd.DataFrame(records)


def test_percent_handles_zero_denominator():
    assert percent(0, 0) == 0.0
    assert percent(1, 3) == 33.33


def test_value_present_rejects_missing_tokens():
    assert value_present("blood")
    assert not value_present("unknown")
    assert not value_present("  ")
    assert not value_present(None)
    assert not value_present(float("nan"))


def test_severity_bands():
    assert severity_from_share(80) == "severe"
    assert severity_from_share(60) == "high"
    assert severity_from_share(30) == "moderate"
    assert severity_from_share(10) == "low"


def test_quality_grades():
    assert quality_grade(90) == "Excellent"
    assert quality_grade(70) == "Good"
    assert quality_grade(50) == "Moderate"
    assert quality_grade(25) == "Poor"
    assert quality_grade(5) == "Very poor"


def test_readiness_tiers():
    assert readiness_tier(1200, 85, 85, 75)[0] == "strict"
    assert readiness_tier(150, 75, 75, 55)[0] == "standard"
    assert readiness_tier(60, 55, 55, 0)[0] == "exploratory"
    assert readiness_tier(10, 90, 90, 90)[0] == "not-ready"
    # Enough assemblies but thin metadata should not reach the higher tiers.
    assert readiness_tier(1200, 40, 40, 10)[0] == "not-ready"


def test_dominance_and_warnings():
    df = build_frame()
    with tempfile.TemporaryDirectory() as out_dir:
        result = generate_quality_analytics(df, out_dir, dataset_label="Testus fakeus")
        for name in (
            "bioproject_dominance.csv",
            "bias_warnings.csv",
            "metadata_readiness.csv",
            "metadata_quality.csv",
        ):
            assert os.path.exists(os.path.join(out_dir, name)), name

    dominance = result["bioproject_dominance"]
    assert dominance["top_1_bioproject_share_percent"] == 58.33
    assert dominance["bioproject_diversity_percent"] == 41.67
    assert dominance["bioprojects_observed"] == 51

    kinds = {row["bias_type"] for row in result["bias_warnings"]}
    assert kinds == {
        "BioProject dominance",
        "country dominance",
        "host dominance",
        "collection year dominance",
    }
    # Sorted most severe first.
    shares = [row["metric_percent"] for row in result["bias_warnings"]]
    assert shares == sorted(shares, reverse=True)


def test_small_datasets_withhold_warnings_but_keep_dominance():
    df = build_frame(rows=10, dominant=10)
    with tempfile.TemporaryDirectory() as out_dir:
        result = generate_quality_analytics(df, out_dir, dataset_label="Tiny", min_assemblies=50)
    assert result["bias_warnings"] == []
    assert result["bioproject_dominance"]["top_1_bioproject_share_percent"] == 100.0


def test_confidence_is_reported_as_unavailable():
    df = build_frame(rows=60, dominant=10)
    with tempfile.TemporaryDirectory() as out_dir:
        result = generate_quality_analytics(df, out_dir, dataset_label="Testus fakeus")
    assert result["metadata_quality"]["standardization_confidence_percent"] == "not available"


def test_missing_columns_do_not_raise():
    df = pd.DataFrame([{"Assembly Accession": f"GCF_{i}"} for i in range(60)])
    with tempfile.TemporaryDirectory() as out_dir:
        result = generate_quality_analytics(df, out_dir, dataset_label="Bare")
    assert result["metadata_quality"]["metadata_quality_score"] == 0.0
    assert result["metadata_readiness"]["readiness_tier"] == "not-ready"


def test_unmapped_geography_is_reported():
    """Values that do not resolve to a known country must not vanish silently."""
    records = (
        [{"Geographic Location": "Western Sahara", "Country": None}] * 7
        + [{"Geographic Location": "Narnia: nowhere", "Country": None}] * 3
        + [{"Geographic Location": "Bangladesh: Dhaka", "Country": "Bangladesh"}] * 50
    )
    with tempfile.TemporaryDirectory() as out_dir:
        result = generate_quality_analytics(pd.DataFrame(records), out_dir, dataset_label="Geo")
        assert os.path.exists(os.path.join(out_dir, "unmapped_geography.csv"))
    rows = {row["raw_geographic_location"]: row["assemblies"] for row in result["unmapped_geography"]}
    assert rows == {"Western Sahara": 7, "Narnia: nowhere": 3}
    # Most frequent first.
    assert result["unmapped_geography"][0]["raw_geographic_location"] == "Western Sahara"


def test_unmapped_geography_empty_when_all_resolve():
    records = [{"Geographic Location": "Bangladesh: Dhaka", "Country": "Bangladesh"}] * 60
    with tempfile.TemporaryDirectory() as out_dir:
        result = generate_quality_analytics(pd.DataFrame(records), out_dir, dataset_label="Geo")
    assert result["unmapped_geography"] == []


def test_empty_frame_returns_empty_summary():
    with tempfile.TemporaryDirectory() as out_dir:
        assert generate_quality_analytics(pd.DataFrame(), out_dir) == {}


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
