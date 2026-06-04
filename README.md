# Milliman IntelliScript Data Engineer Assessment

This project parses C-CDA clinical documents, extracts patient demographics, medications, and problems, combines the clinical domains with supplied diagnosis/RX claims, and writes review-friendly outputs that can be imported directly into Databricks.

## What the pipeline does

1. Reads every XML file from `ccda_files/`.
2. Uses the first segment of each CCDA filename as `member_id`; this matches `MemberID` in the claims files.
3. Parses C-CDA sections by LOINC section code:
   - Problems: `11450-4`
   - Medications: `10160-0`
4. Extracts normalized clinical domains:
   - `dim_patient`
   - `clinical_medications`
   - `clinical_problems`
5. Loads supplied claims data:
   - `claims_diagnosis` from `data_engineer_exam_claims_final.csv`
   - `claims_rx` from `data_engineer_exam_rx_final.csv`
6. Combines clinical and claims data into `patient_clinical_claims_summary`.
7. Writes outputs as CSV and SQLite. Parquet is also attempted when `pyarrow` or `fastparquet` is installed.

## Run instructions

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
./run_pipeline.sh
```

Alternative direct command:

```bash
python -m src.ccda_pipeline --input-dir . --output-dir outputs
```

## Output tables

After running, outputs are written under `outputs/`:

```text
outputs/
  csv/
    dim_patient.csv
    clinical_medications.csv
    clinical_problems.csv
    claims_diagnosis.csv
    claims_rx.csv
    patient_clinical_claims_summary.csv
    pipeline_audit.csv
  parquet/                  # populated when pyarrow/fastparquet is available
  assessment_output.sqlite
  run_metrics.json
```

## Current run metrics

The current assessment dataset produced:

```json
{
  "dim_patient": 569,
  "clinical_medications": 12715,
  "clinical_problems": 8268,
  "claims_diagnosis": 2019,
  "claims_rx": 541,
  "patient_clinical_claims_summary": 24,
  "pipeline_audit": 569,
  "input_xml_files": 569,
  "unique_claim_members": 24
}
```

## Databricks import example

```python
base_path = "/FileStore/milliman_assessment/csv"

dim_patient = spark.read.option("header", True).option("inferSchema", True).csv(f"{base_path}/dim_patient.csv")
clinical_medications = spark.read.option("header", True).option("inferSchema", True).csv(f"{base_path}/clinical_medications.csv")
clinical_problems = spark.read.option("header", True).option("inferSchema", True).csv(f"{base_path}/clinical_problems.csv")
claims_diagnosis = spark.read.option("header", True).option("inferSchema", True).csv(f"{base_path}/claims_diagnosis.csv")
claims_rx = spark.read.option("header", True).option("inferSchema", True).csv(f"{base_path}/claims_rx.csv")
summary = spark.read.option("header", True).option("inferSchema", True).csv(f"{base_path}/patient_clinical_claims_summary.csv")

for name, df in {
    "dim_patient": dim_patient,
    "clinical_medications": clinical_medications,
    "clinical_problems": clinical_problems,
    "claims_diagnosis": claims_diagnosis,
    "claims_rx": claims_rx,
    "patient_clinical_claims_summary": summary,
}.items():
    df.write.mode("overwrite").format("delta").saveAsTable(f"assessment.{name}")
```

## Pipeline design I would describe in the interview

For a production-grade implementation, I would structure this as a medallion pipeline:

```text
Raw files / source systems
        |
        v
Bronze: immutable landing
  - raw CCDA XML
  - raw diagnosis claims CSV
  - raw RX claims CSV
  - ingestion audit and file checksums
        |
        v
Silver: parsed and conformed domains
  - patient demographic domain
  - medication domain
  - problem/condition domain
  - diagnosis claims domain
  - RX claims domain
  - data quality checks, type normalization, deduplication
        |
        v
Gold: interview/business-ready marts
  - patient clinical + claims summary
  - member condition timeline
  - medication exposure timeline
  - claim-cost rollups
  - CDM-ready mapping tables
```

Key production improvements:

- Use Databricks Auto Loader for incremental CCDA/claims ingestion.
- Store raw XML and CSV records in Delta Bronze with file metadata, load timestamp, checksum, and source system.
- Use Delta expectations or DLT/Lakeflow expectations for required keys, malformed XML, duplicate files, and invalid dates.
- Add a terminology normalization layer for SNOMED, ICD-10, RxNorm, NDC, and LOINC.
- Add a deterministic and probabilistic patient matching layer if file-level member identifiers are not guaranteed.
- Add a pipeline audit table with row counts, failed files, schema drift, and reconciliation metrics.
- Add CI tests with small fixture XML files.

## FHIR / HL7 / OMOP structure

The parsed domains can be fed into either FHIR-aligned resources or OMOP CDM tables.

### FHIR-oriented mapping

| Current output | FHIR resource | Key mapping |
|---|---|---|
| `dim_patient` | `Patient` | `member_id -> Patient.identifier`, name, gender, address |
| `clinical_problems` | `Condition` | `member_id -> subject`, SNOMED/ICD code, onset, abatement, status |
| `clinical_medications` | `MedicationStatement` or `MedicationRequest` | RxNorm/NDC/code, dosage, route, effective date |
| `claims_diagnosis` | `Claim` / `ExplanationOfBenefit` | claim ID, dates, diagnosis codes, paid/allowed amounts |
| `claims_rx` | `Claim` / `ExplanationOfBenefit` plus medication reference | NDC, days supply, quantity, paid/allowed amounts |

### OMOP-oriented mapping

| Current output | OMOP table | Notes |
|---|---|---|
| `dim_patient` | `PERSON` | Needs gender, birth date, location normalization |
| `clinical_problems` | `CONDITION_OCCURRENCE` | Map SNOMED/ICD to `condition_concept_id` using vocabulary tables |
| `clinical_medications` | `DRUG_EXPOSURE` | Map RxNorm/NDC to `drug_concept_id`; dosage and days supply where available |
| `claims_diagnosis` | `VISIT_OCCURRENCE`, `CONDITION_OCCURRENCE`, `COST` | Claim header/line modeling; financials to COST |
| `claims_rx` | `DRUG_EXPOSURE`, `COST` | NDC-driven drug exposure plus claim financials |

## AI usage disclosure

AI assistance was used to accelerate assessment scaffolding, code generation, README drafting, and pipeline design explanation. The generated code was reviewed and executed against the supplied repository, and the included `outputs/run_metrics.json` reflects an actual local run.
