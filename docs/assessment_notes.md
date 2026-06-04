# Assessment Notes

## Main assumptions

- Each CCDA XML file represents one document for one patient/applicant.
- The first underscore-delimited component of the XML filename is treated as the assessment `member_id`.
- That `member_id` joins to `MemberID` in both supplied claims files.
- Multiple CCDA documents can exist for the same member, so clinical domains are stored at document grain and summarized at member grain.
- CCDA section extraction uses LOINC section codes rather than display titles because titles vary across vendors.

## Why I chose CSV + SQLite outputs

CSV is easy for reviewers to inspect and import into Databricks. SQLite gives a quick local database option for SQL review without requiring external services. The pipeline also attempts Parquet output when a Parquet engine is installed, which is what I would prefer for lakehouse ingestion.

## Data quality checks included

- File-level audit record for every XML file.
- Failed XML parse capture without stopping the batch.
- Stable record IDs generated from member, file, ordinal, and clinical code/name.
- Patient/member summary reconciles clinical and claims row counts.

## Improvements I would add with more time

- Add richer C-CDA template coverage for more vendor variations.
- Normalize code systems into canonical terminology dimensions.
- Add RxNorm and NDC crosswalks to combine CCDA medication names/codes with RX claims.
- Add ICD diagnosis unpivoting from `ICDDiag1...ICDDiagN` into a clean condition claim fact table.
- Add Great Expectations or Databricks DLT expectations for production-grade quality checks.
- Add a small synthetic XML fixture suite with expected parsed outputs.
- Add incremental watermarking and checkpointing for Databricks production runs.
