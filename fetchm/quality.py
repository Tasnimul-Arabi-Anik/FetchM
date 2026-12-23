"""Dataset-level metadata quality analytics.

Ported from the FetchM web app's ``global_insights`` generator and adapted to a
single standalone run. The web app scores many taxa across a whole corpus
snapshot; here the same measures are applied to the one dataset being fetched.

Four artefacts are written next to the other metadata outputs:

``bioproject_dominance.csv``
    Share of assemblies held by the top 1, 5 and 10 BioProjects.
``bias_warnings.csv``
    Structured warnings where one BioProject, country, host or collection year
    accounts for an outsized share of the dataset.
``metadata_readiness.csv``
    Readiness tier (strict / standard / exploratory / not-ready) with the
    thresholds that produced it.
``metadata_quality.csv``
    Weighted completeness score and letter grade.
``unmapped_geography.csv``
    Raw geographic values that did not resolve to a known country.

One web app measure is deliberately absent. Its per-field confidence summary is
derived from standardization confidence columns, which the standalone tool does
not produce because it does not standardize. Rather than invent a substitute,
``standardization_confidence_percent`` is reported as "not available" and its
weight is redistributed across the measures that can be computed.
"""

from __future__ import annotations

import csv
import logging
import os
from collections import Counter
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd

# A dataset smaller than this makes share percentages too noisy to act on, so
# dominance is still reported but warnings are withheld.
DEFAULT_BIAS_MIN_ASSEMBLIES = 50

# Thresholds carried over from the web app, highest tier first.
READINESS_TIERS: Sequence[tuple[str, int, float, float, float, str]] = (
    ("strict", 1000, 80.0, 80.0, 70.0,
     ">=1,000 assemblies, >=80% country, >=80% host/source, >=70% collection year"),
    ("standard", 100, 70.0, 70.0, 50.0,
     ">=100 assemblies, >=70% country, >=70% host/source, >=50% collection year"),
    ("exploratory", 50, 50.0, 50.0, 0.0,
     ">=50 assemblies, >=50% country and host/source"),
)

# Weights from the web app's calculate_taxon_quality.
QUALITY_WEIGHTS: Dict[str, float] = {
    "country_completeness_percent": 0.20,
    "host_or_source_completeness_percent": 0.20,
    "collection_year_completeness_percent": 0.15,
    "assembly_quality_availability_percent": 0.15,
    "bioproject_diversity_percent": 0.10,
    "isolation_source_completeness_percent": 0.10,
}

BIOPROJECT_FIELDS = ("Assembly BioProject Accession", "BioProject Accession", "bioproject_accession")

SEVERITY_ORDER = {"severe": 0, "high": 1, "moderate": 2, "low": 3}


def _missing_tokens() -> set:
    """Reuse metadata.py's vocabulary so "usable" means the same thing here."""
    try:
        from fetchm.metadata import MISSING_VALUE_TOKENS

        return set(MISSING_VALUE_TOKENS)
    except Exception:  # pragma: no cover - defensive only
        return {"", "unknown", "absent", "missing", "na", "n/a", "none", "null", "not applicable"}


def value_present(value: Any, tokens: Optional[set] = None) -> bool:
    if value is None:
        return False
    try:
        if pd.isna(value):
            return False
    except (TypeError, ValueError):
        pass
    text = str(value).strip()
    if not text:
        return False
    return text.lower() not in (tokens if tokens is not None else _missing_tokens())


def percent(numerator: float, denominator: float) -> float:
    if not denominator:
        return 0.0
    return round(100.0 * float(numerator) / float(denominator), 2)


def severity_from_share(value: float) -> str:
    if value >= 75:
        return "severe"
    if value >= 50:
        return "high"
    if value >= 25:
        return "moderate"
    return "low"


def denominator_note(total: int, scope: str) -> str:
    return f"Denominator: {int(total or 0):,} {scope}."


def readiness_tier(assemblies: int, country: float, host_source: float, year: float) -> tuple[str, str]:
    for name, min_rows, min_country, min_host_source, min_year, rationale in READINESS_TIERS:
        if assemblies >= min_rows and country >= min_country and host_source >= min_host_source and year >= min_year:
            return name, rationale
    return "not-ready", "Below exploratory metadata-readiness thresholds"


def quality_grade(score: float) -> str:
    if score >= 85:
        return "Excellent"
    if score >= 70:
        return "Good"
    if score >= 50:
        return "Moderate"
    if score >= 25:
        return "Poor"
    return "Very poor"


def _first_present_column(df: pd.DataFrame, candidates: Sequence[str]) -> Optional[str]:
    for name in candidates:
        if name in df.columns:
            return name
    return None


def _present_mask(df: pd.DataFrame, column: Optional[str], tokens: set) -> pd.Series:
    """Vectorised equivalent of value_present() across a column."""
    if not column or column not in df.columns:
        return pd.Series(False, index=df.index)
    series = df[column]
    text = series.astype(str).str.strip()
    return series.notna() & (text != "") & ~text.str.lower().isin(tokens)


def _usable_count(df: pd.DataFrame, column: Optional[str], tokens: set) -> int:
    return int(_present_mask(df, column, tokens).sum())


def _counter_for(df: pd.DataFrame, column: Optional[str], tokens: set) -> Counter:
    counter: Counter = Counter()
    if not column or column not in df.columns:
        return counter
    for value in df[column]:
        if value_present(value, tokens):
            counter[str(value).strip()] += 1
    return counter


def write_csv(path: str, rows: List[Dict[str, Any]], fieldnames: Sequence[str]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(fieldnames))
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def build_bioproject_dominance(df: pd.DataFrame, dataset_label: str, tokens: set) -> Dict[str, Any]:
    total = len(df)
    column = _first_present_column(df, BIOPROJECT_FIELDS)
    counter = _counter_for(df, column, tokens)
    top = counter.most_common(10)
    top1 = top[0][1] if top else 0
    top5 = sum(count for _, count in top[:5])
    top10 = sum(count for _, count in top[:10])
    # With no BioProject information at all, diversity cannot be demonstrated.
    # The web app makes the same conservative assumption rather than crediting
    # an absent field as perfectly diverse.
    diversity = round(max(0.0, 100.0 - percent(top1, total)), 2) if counter else 0.0
    return {
        "dataset": dataset_label,
        "assemblies": total,
        "bioprojects_observed": len(counter),
        "assemblies_with_bioproject": int(sum(counter.values())),
        "top_bioproject": top[0][0] if top else "not recorded",
        "top_1_bioproject_share_percent": percent(top1, total),
        "top_5_bioproject_share_percent": percent(top5, total),
        "top_10_bioproject_share_percent": percent(top10, total),
        "bioproject_diversity_percent": diversity,
        "denominator": total,
        "denominator_note": denominator_note(total, "assemblies in this dataset"),
    }


def build_bias_warnings(
    df: pd.DataFrame,
    dataset_label: str,
    dominance: Dict[str, Any],
    tokens: set,
    min_assemblies: int,
) -> List[Dict[str, Any]]:
    total = len(df)
    warnings: List[Dict[str, Any]] = []
    if total < min_assemblies:
        logging.info(
            "Bias warnings withheld: %s assemblies is below the --bias-min-assemblies threshold of %s. "
            "Dominance figures are still reported.",
            total,
            min_assemblies,
        )
        return warnings

    def add(bias_type: str, share: float, message: str) -> None:
        warnings.append(
            {
                "dataset": dataset_label,
                "assemblies": total,
                "bias_type": bias_type,
                "severity": severity_from_share(share),
                "metric_percent": share,
                "denominator": total,
                "denominator_note": denominator_note(total, "assemblies in this dataset"),
                "warning": message,
            }
        )

    top5 = float(dominance.get("top_5_bioproject_share_percent") or 0.0)
    if top5 >= 30:
        add(
            "BioProject dominance",
            top5,
            f"{top5}% of assemblies come from the top five BioProjects. "
            "Downstream analyses should consider BioProject-aware sampling.",
        )

    for label, candidates in (
        ("country", ("Country", "Geographic Location")),
        ("host", ("Host",)),
        ("collection year", ("Collection Date",)),
    ):
        column = _first_present_column(df, candidates)
        counter = _counter_for(df, column, tokens)
        if not counter:
            continue
        top_label, top_count = counter.most_common(1)[0]
        share = percent(top_count, total)
        if share >= 50:
            add(
                f"{label} dominance",
                share,
                f"This dataset is dominated by {label} '{top_label}' ({share}% of assemblies).",
            )

    warnings.sort(key=lambda row: (SEVERITY_ORDER.get(str(row["severity"]), 9), -float(row["metric_percent"])))
    return warnings


def build_unmapped_geography(df: pd.DataFrame, tokens: set) -> List[Dict[str, Any]]:
    """Raw geographic values that did not resolve to a known country.

    extract_country() returns None for any value absent from COUNTRY_MAPPING,
    which keeps the Country column clean but would otherwise discard real
    places silently. Listing them here means nothing is lost without a trace.
    """
    if "Geographic Location" not in df.columns:
        return []
    total = len(df)
    geo_present = _present_mask(df, "Geographic Location", tokens)
    if "Country" in df.columns:
        country_present = _present_mask(df, "Country", tokens)
    else:
        country_present = pd.Series(False, index=df.index)
    unresolved = df.loc[geo_present & ~country_present, "Geographic Location"]
    counter = Counter(str(value).strip() for value in unresolved)
    return [
        {
            "raw_geographic_location": value,
            "assemblies": count,
            "percent_of_dataset": percent(count, total),
            "denominator": total,
            "denominator_note": denominator_note(total, "assemblies in this dataset"),
        }
        for value, count in counter.most_common()
    ]


def build_quality_and_readiness(
    df: pd.DataFrame,
    dataset_label: str,
    dominance: Dict[str, Any],
    tokens: set,
    quality_df: Optional[pd.DataFrame] = None,
) -> tuple[Dict[str, Any], Dict[str, Any]]:
    total = len(df)
    country_column = _first_present_column(df, ("Country", "Geographic Location"))
    country = percent(_usable_count(df, country_column, tokens), total)
    year = percent(_usable_count(df, _first_present_column(df, ("Collection Date",)), tokens), total)
    isolation = percent(_usable_count(df, _first_present_column(df, ("Isolation Source",)), tokens), total)

    host_column = _first_present_column(df, ("Host",))
    source_column = _first_present_column(df, ("Isolation Source",))
    host_or_source = int(
        (_present_mask(df, host_column, tokens) | _present_mask(df, source_column, tokens)).sum()
    )
    host_or_source_percent = percent(host_or_source, total)

    # Assembly quality availability: CheckM completeness or an ANI check verdict.
    quality_available = 0
    source_frame = quality_df if quality_df is not None else df
    if len(source_frame):
        checkm_column = _first_present_column(source_frame, ("CheckM completeness",))
        ani_column = _first_present_column(source_frame, ("ANI Check status",))
        quality_available = int(
            (
                _present_mask(source_frame, checkm_column, tokens)
                | _present_mask(source_frame, ani_column, tokens)
            ).sum()
        )
    quality_percent = percent(quality_available, len(source_frame) or total)

    components = {
        "country_completeness_percent": country,
        "host_or_source_completeness_percent": host_or_source_percent,
        "collection_year_completeness_percent": year,
        "assembly_quality_availability_percent": quality_percent,
        "bioproject_diversity_percent": float(dominance.get("bioproject_diversity_percent") or 0.0),
        "isolation_source_completeness_percent": isolation,
    }
    weight_total = sum(QUALITY_WEIGHTS.values())
    score = round(sum(QUALITY_WEIGHTS[name] * value for name, value in components.items()) / weight_total, 2)

    quality_row: Dict[str, Any] = {
        "dataset": dataset_label,
        "assemblies": total,
        "metadata_quality_score": score,
        "metadata_quality_grade": quality_grade(score),
        **{name: round(value, 2) for name, value in components.items()},
        "standardization_confidence_percent": "not available",
        "score_note": (
            "Weights follow the FetchM web app, renormalised over the six measures available here. "
            "The web app's standardization confidence term is excluded because the standalone tool "
            "does not standardize."
        ),
        "denominator": total,
        "denominator_note": denominator_note(total, "assemblies in this dataset"),
    }

    tier, rationale = readiness_tier(total, country, host_or_source_percent, year)
    readiness_row = {
        "dataset": dataset_label,
        "assemblies": total,
        "readiness_tier": tier,
        "readiness_rationale": rationale,
        "country_completeness_percent": country,
        "host_or_source_completeness_percent": host_or_source_percent,
        "collection_year_completeness_percent": year,
        "denominator": total,
        "denominator_note": denominator_note(total, "assemblies in this dataset"),
    }
    return quality_row, readiness_row


def generate_quality_analytics(
    df: pd.DataFrame,
    output_dir: str,
    *,
    dataset_label: str = "dataset",
    quality_df: Optional[pd.DataFrame] = None,
    min_assemblies: int = DEFAULT_BIAS_MIN_ASSEMBLIES,
) -> Dict[str, Any]:
    """Write the four quality artefacts and return a summary dictionary."""
    if df is None or df.empty:
        logging.warning("Quality analytics skipped: no rows available.")
        return {}

    tokens = _missing_tokens()
    dominance = build_bioproject_dominance(df, dataset_label, tokens)
    warnings = build_bias_warnings(df, dataset_label, dominance, tokens, min_assemblies)
    quality_row, readiness_row = build_quality_and_readiness(df, dataset_label, dominance, tokens, quality_df)

    os.makedirs(output_dir, exist_ok=True)
    dominance_path = os.path.join(output_dir, "bioproject_dominance.csv")
    warnings_path = os.path.join(output_dir, "bias_warnings.csv")
    readiness_path = os.path.join(output_dir, "metadata_readiness.csv")
    quality_path = os.path.join(output_dir, "metadata_quality.csv")

    write_csv(dominance_path, [dominance], list(dominance.keys()))
    warning_fields = [
        "dataset", "assemblies", "bias_type", "severity",
        "metric_percent", "denominator", "denominator_note", "warning",
    ]
    write_csv(warnings_path, warnings, warning_fields)
    write_csv(readiness_path, [readiness_row], list(readiness_row.keys()))
    write_csv(quality_path, [quality_row], list(quality_row.keys()))

    unmapped = build_unmapped_geography(df, tokens)
    unmapped_path = os.path.join(output_dir, "unmapped_geography.csv")
    write_csv(
        unmapped_path,
        unmapped,
        ["raw_geographic_location", "assemblies", "percent_of_dataset", "denominator", "denominator_note"],
    )

    logging.info("BioProject dominance saved to %s", dominance_path)
    if unmapped:
        logging.warning(
            "%s geographic value(s) did not resolve to a known country, covering %s assemblies. See %s",
            len(unmapped),
            sum(int(row["assemblies"]) for row in unmapped),
            unmapped_path,
        )
    logging.info(
        "Bias warnings saved to %s (%s warning(s))",
        warnings_path,
        len(warnings),
    )
    logging.info(
        "Metadata readiness saved to %s (tier: %s)",
        readiness_path,
        readiness_row["readiness_tier"],
    )
    logging.info(
        "Metadata quality saved to %s (score %.2f, %s)",
        quality_path,
        quality_row["metadata_quality_score"],
        quality_row["metadata_quality_grade"],
    )
    for warning in warnings:
        logging.warning("[%s] %s", warning["severity"], warning["warning"])

    return {
        "bioproject_dominance": dominance,
        "bias_warnings": warnings,
        "metadata_readiness": readiness_row,
        "metadata_quality": quality_row,
        "unmapped_geography": unmapped,
    }
