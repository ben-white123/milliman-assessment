# Databricks helper script. Upload outputs/csv to DBFS or cloud storage first.
base_path = "/FileStore/milliman_assessment/csv"
tables = [
    "dim_patient",
    "clinical_medications",
    "clinical_problems",
    "claims_diagnosis",
    "claims_rx",
    "patient_clinical_claims_summary",
    "pipeline_audit",
]

spark.sql("CREATE DATABASE IF NOT EXISTS assessment")
for table in tables:
    df = spark.read.option("header", True).option("inferSchema", True).csv(f"{base_path}/{table}.csv")
    df.write.mode("overwrite").format("delta").saveAsTable(f"assessment.{table}")
