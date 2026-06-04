"""CCDA + claims pipeline for Milliman IntelliScript Data Engineer assessment.

The pipeline parses C-CDA XML files into patient, medication, and problem domains,
combines those domains with diagnosis and pharmacy claims, and writes Databricks-
ready CSV/Parquet outputs plus a SQLite database for quick review.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import xml.etree.ElementTree as ET

import pandas as pd

NS = {"cda": "urn:hl7-org:v3"}
CCDA_SECTION_CODES = {
    "problems": {"11450-4"},
    "medications": {"10160-0"},
}


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = " ".join(str(value).replace("\n", " ").replace("\t", " ").split())
    return text or None


def parse_ts(value: str | None) -> str | None:
    """Convert common HL7 timestamp strings into ISO dates/timestamps when possible."""
    value = clean_text(value)
    if not value:
        return None
    digits = re.sub(r"[^0-9]", "", value)
    for fmt, length in (("%Y%m%d%H%M%S", 14), ("%Y%m%d%H%M", 12), ("%Y%m%d", 8), ("%Y%m", 6), ("%Y", 4)):
        if len(digits) >= length:
            try:
                return datetime.strptime(digits[:length], fmt).date().isoformat() if length <= 8 else datetime.strptime(digits[:length], fmt).isoformat()
            except ValueError:
                continue
    return value


def attr(node: ET.Element | None, name: str) -> str | None:
    return clean_text(node.attrib.get(name)) if node is not None else None


def text_content(node: ET.Element | None) -> str | None:
    if node is None:
        return None
    return clean_text(" ".join(node.itertext()))


def first(node: ET.Element, path: str) -> ET.Element | None:
    return node.find(path, NS)


def all_nodes(node: ET.Element, path: str) -> list[ET.Element]:
    return list(node.findall(path, NS))


def stable_id(*parts: Any) -> str:
    joined = "||".join(clean_text(p) or "" for p in parts)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def member_id_from_filename(path: Path) -> str:
    # File format is <MemberID>_<document-hash>_masked.xml.
    return path.name.split("_", 1)[0]


def section_by_code(root: ET.Element, codes: set[str]) -> list[ET.Element]:
    sections = []
    for section in root.findall(".//cda:section", NS):
        code = first(section, "cda:code")
        if attr(code, "code") in codes:
            sections.append(section)
    return sections


def parse_patient(root: ET.Element, file_path: Path) -> dict[str, Any]:
    role = first(root, ".//cda:recordTarget/cda:patientRole")
    patient = first(role, "cda:patient") if role is not None else None
    name = first(patient, "cda:name") if patient is not None else None
    addr = first(role, "cda:addr") if role is not None else None
    doc_id = first(root, "cda:id")
    return {
        "member_id": member_id_from_filename(file_path),
        "source_file": file_path.name,
        "document_root_id": attr(doc_id, "root"),
        "document_extension_id": attr(doc_id, "extension"),
        "document_effective_time": parse_ts(attr(first(root, "cda:effectiveTime"), "value")),
        "patient_source_id": attr(first(role, "cda:id") if role is not None else None, "extension"),
        "first_name": text_content(first(name, "cda:given") if name is not None else None),
        "last_name": text_content(first(name, "cda:family") if name is not None else None),
        "gender": attr(first(patient, "cda:administrativeGenderCode") if patient is not None else None, "code"),
        "birth_time_raw": attr(first(patient, "cda:birthTime") if patient is not None else None, "value"),
        "city": text_content(first(addr, "cda:city") if addr is not None else None),
        "state": text_content(first(addr, "cda:state") if addr is not None else None),
        "postal_code": text_content(first(addr, "cda:postalCode") if addr is not None else None),
        "parsed_at_utc": now_utc(),
    }


def medication_rows(root: ET.Element, file_path: Path) -> list[dict[str, Any]]:
    rows = []
    member_id = member_id_from_filename(file_path)
    for section in section_by_code(root, CCDA_SECTION_CODES["medications"]):
        candidate_meds = []
        for med in section.findall(".//cda:substanceAdministration", NS):
            template_roots = {attr(t, "root") for t in med.findall("cda:templateId", NS)}
            # C-CDA Medication Activity. This avoids double-counting nested supply/order nodes.
            if "2.16.840.1.113883.10.20.22.4.16" in template_roots:
                candidate_meds.append(med)
        if not candidate_meds:
            candidate_meds = section.findall(".//cda:substanceAdministration", NS)
        for idx, med in enumerate(candidate_meds, start=1):
            code = first(med, ".//cda:consumable/cda:manufacturedProduct//cda:code")
            effective = first(med, "cda:effectiveTime")
            if effective is None:
                effective = first(med, ".//cda:effectiveTime")
            dose = first(med, "cda:doseQuantity")
            rows.append({
                "medication_record_id": stable_id(member_id, file_path.name, idx, attr(code, "code"), attr(code, "displayName")),
                "member_id": member_id,
                "source_file": file_path.name,
                "medication_name": attr(code, "displayName") or text_content(first(code, "cda:originalText") if code is not None else None),
                "medication_code": attr(code, "code"),
                "medication_code_system": attr(code, "codeSystem"),
                "medication_code_system_name": attr(code, "codeSystemName"),
                "status_code": attr(first(med, "cda:statusCode"), "code"),
                "effective_time": parse_ts(attr(effective, "value")),
                "dose_value": attr(dose, "value"),
                "dose_unit": attr(dose, "unit"),
                "route_code": attr(first(med, "cda:routeCode"), "code"),
                "route_display": attr(first(med, "cda:routeCode"), "displayName"),
                "sig_text": text_content(first(med, "cda:text")),
                "parsed_at_utc": now_utc(),
            })
    return rows


def problem_rows(root: ET.Element, file_path: Path) -> list[dict[str, Any]]:
    rows = []
    member_id = member_id_from_filename(file_path)
    for section in section_by_code(root, CCDA_SECTION_CODES["problems"]):
        observations = []
        for obs in section.findall(".//cda:observation", NS):
            template_roots = {attr(t, "root") for t in obs.findall("cda:templateId", NS)}
            obs_code = first(obs, "cda:code")
            if "2.16.840.1.113883.10.20.22.4.4" in template_roots or attr(obs_code, "code") == "55607006":
                observations.append(obs)
        for idx, obs in enumerate(observations, start=1):
            value = first(obs, "cda:value")
            code = value if value is not None and (attr(value, "displayName") or attr(value, "code")) else first(obs, "cda:code")
            if not (attr(code, "displayName") or attr(code, "code")):
                continue
            effective = first(obs, "cda:effectiveTime/cda:low")
            if effective is None:
                effective = first(obs, "cda:effectiveTime")
            high = first(obs, "cda:effectiveTime/cda:high")
            status = None
            for child_obs in obs.findall(".//cda:observation", NS):
                child_code = first(child_obs, "cda:code")
                if attr(child_code, "code") == "33999-4":
                    status = first(child_obs, "cda:value")
                    break
            rows.append({
                "problem_record_id": stable_id(member_id, file_path.name, idx, attr(code, "code"), attr(code, "displayName")),
                "member_id": member_id,
                "source_file": file_path.name,
                "problem_name": attr(code, "displayName") or text_content(first(code, "cda:originalText") if code is not None else None),
                "problem_code": attr(code, "code"),
                "problem_code_system": attr(code, "codeSystem"),
                "problem_code_system_name": attr(code, "codeSystemName"),
                "onset_date": parse_ts(attr(effective, "value")),
                "resolved_date": parse_ts(attr(high, "value")),
                "status": attr(status, "displayName") or attr(first(obs, "cda:statusCode"), "code"),
                "parsed_at_utc": now_utc(),
            })
    return rows


def parse_ccda_file(path: Path) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    try:
        root = ET.parse(path).getroot()
        patient = parse_patient(root, path)
        meds = medication_rows(root, path)
        probs = problem_rows(root, path)
        audit = {"source_file": path.name, "member_id": member_id_from_filename(path), "status": "SUCCESS", "medication_count": len(meds), "problem_count": len(probs), "error": None}
        return patient, meds, probs, audit
    except Exception as exc:  # keep batch running and capture bad docs
        return {}, [], [], {"source_file": path.name, "member_id": member_id_from_filename(path), "status": "FAILED", "medication_count": 0, "problem_count": 0, "error": repr(exc)}


def load_claims(input_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    diagnosis = pd.read_csv(input_dir / "data_engineer_exam_claims_final.csv", dtype={"MemberID": "string"})
    rx = pd.read_csv(input_dir / "data_engineer_exam_rx_final.csv", dtype={"MemberID": "string", "NDC": "string"})
    diagnosis.columns = [c.strip() for c in diagnosis.columns]
    rx.columns = [c.strip() for c in rx.columns]
    return diagnosis, rx


def build_patient_summary(patients: pd.DataFrame, meds: pd.DataFrame, problems: pd.DataFrame, diagnosis: pd.DataFrame, rx: pd.DataFrame) -> pd.DataFrame:
    base = patients.sort_values(["member_id", "document_effective_time", "source_file"]).drop_duplicates("member_id", keep="last")
    summary = base[["member_id", "first_name", "last_name", "gender", "birth_time_raw", "city", "state", "postal_code"]].copy()
    def merge_agg(series: pd.Series, output_name: str) -> None:
        nonlocal summary
        if series.empty:
            summary[output_name] = 0
            return
        frame = series.rename(output_name).reset_index()
        frame = frame.rename(columns={frame.columns[0]: "member_id"})
        summary = summary.merge(frame, on="member_id", how="left")

    merge_agg(meds.groupby("member_id").size() if not meds.empty else pd.Series(dtype="int64"), "ccda_medication_count")
    merge_agg(problems.groupby("member_id").size() if not problems.empty else pd.Series(dtype="int64"), "ccda_problem_count")
    merge_agg(diagnosis.groupby("MemberID").size(), "diagnosis_claim_count")
    merge_agg(rx.groupby("MemberID").size(), "rx_claim_count")
    merge_agg(diagnosis.groupby("MemberID")["Paid"].sum(min_count=1) if "Paid" in diagnosis else pd.Series(dtype="float64"), "diagnosis_paid_total")
    merge_agg(rx.groupby("MemberID")["Paid"].sum(min_count=1) if "Paid" in rx else pd.Series(dtype="float64"), "rx_paid_total")
    count_cols = [c for c in summary.columns if c.endswith("_count")]
    total_cols = [c for c in summary.columns if c.endswith("_total")]
    summary[count_cols] = summary[count_cols].fillna(0).astype(int)
    summary[total_cols] = summary[total_cols].fillna(0.0)
    return summary


def write_outputs(output_dir: Path, tables: dict[str, pd.DataFrame]) -> None:
    csv_dir = output_dir / "csv"
    parquet_dir = output_dir / "parquet"
    csv_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir.mkdir(parents=True, exist_ok=True)
    db_path = output_dir / "assessment_output.sqlite"
    with sqlite3.connect(db_path) as conn:
        for name, df in tables.items():
            df.to_csv(csv_dir / f"{name}.csv", index=False)
            try:
                df.to_parquet(parquet_dir / f"{name}.parquet", index=False)
            except Exception as exc:
                logging.warning("Skipping parquet for %s because parquet engine is unavailable: %s", name, exc)
            df.to_sql(name, conn, if_exists="replace", index=False)


def run(input_dir: Path, output_dir: Path) -> dict[str, Any]:
    ccda_dir = input_dir / "ccda_files"
    xml_files = sorted(ccda_dir.glob("*.xml"))
    patients, meds, problems, audit = [], [], [], []
    for xml_file in xml_files:
        p, m, pr, a = parse_ccda_file(xml_file)
        if p:
            patients.append(p)
        meds.extend(m)
        problems.extend(pr)
        audit.append(a)

    patients_df = pd.DataFrame(patients).drop_duplicates(["member_id", "source_file"])
    meds_df = pd.DataFrame(meds)
    problems_df = pd.DataFrame(problems)
    audit_df = pd.DataFrame(audit)
    diagnosis_df, rx_df = load_claims(input_dir)
    summary_df = build_patient_summary(patients_df, meds_df, problems_df, diagnosis_df, rx_df)

    diagnosis_enriched = diagnosis_df.merge(summary_df[["member_id", "ccda_medication_count", "ccda_problem_count"]], left_on="MemberID", right_on="member_id", how="left").drop(columns=["member_id"])
    rx_enriched = rx_df.merge(summary_df[["member_id", "ccda_medication_count", "ccda_problem_count"]], left_on="MemberID", right_on="member_id", how="left").drop(columns=["member_id"])

    tables = {
        "dim_patient": patients_df,
        "clinical_medications": meds_df,
        "clinical_problems": problems_df,
        "claims_diagnosis": diagnosis_enriched,
        "claims_rx": rx_enriched,
        "patient_clinical_claims_summary": summary_df,
        "pipeline_audit": audit_df,
    }
    write_outputs(output_dir, tables)

    metrics = {name: int(len(df)) for name, df in tables.items()}
    metrics.update({"input_xml_files": len(xml_files), "unique_claim_members": int(diagnosis_df.MemberID.nunique()), "run_completed_at_utc": now_utc()})
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "run_metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description="Parse CCDA XML and combine with diagnosis/RX claims.")
    parser.add_argument("--input-dir", type=Path, default=Path("."), help="Repo/input directory containing ccda_files and CSVs")
    parser.add_argument("--output-dir", type=Path, default=Path("outputs"), help="Directory for CSV, Parquet, SQLite outputs")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    metrics = run(args.input_dir, args.output_dir)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
