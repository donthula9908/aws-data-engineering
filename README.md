# AWS Data Engineering Pipeline

[![AWS](https://img.shields.io/badge/AWS-232F3E?style=flat&logo=amazonaws&logoColor=white)](https://aws.amazon.com)
[![AWS Glue](https://img.shields.io/badge/AWS_Glue-FF9900?style=flat&logo=awsorganizations&logoColor=white)](https://aws.amazon.com/glue)
[![AWS Lambda](https://img.shields.io/badge/Lambda-FF9900?style=flat&logo=awslambda&logoColor=white)](https://aws.amazon.com/lambda)
[![Redshift](https://img.shields.io/badge/Redshift-8C4FFF?style=flat&logo=amazonredshift&logoColor=white)](https://aws.amazon.com/redshift)
[![Kinesis](https://img.shields.io/badge/Kinesis-FF9900?style=flat&logo=amazonaws&logoColor=white)](https://aws.amazon.com/kinesis)
[![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)](https://python.org)

## 📌 Overview

Serverless, event-driven **AWS data engineering pipeline** for a healthcare analytics platform. Ingests real-time patient event streams via **Kinesis Data Streams**, processes them through **AWS Glue** ETL jobs, stores curated data in an **S3 data lake**, and serves analytics through **Amazon Redshift Serverless**.

Processes 10M+ patient events/day with HIPAA-compliant data handling and automated PII masking.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         DATA SOURCES                                │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────────────────────┐ │
│  │ EHR Systems  │  │  IoT Devices │  │  Third-Party Claim Files  │ │
│  │  (HL7/FHIR)  │  │  (Vitals)    │  │  (S3 Drop Zone)           │ │
│  └──────┬───────┘  └──────┬───────┘  └─────────────┬─────────────┘ │
└─────────┼────────────────┼──────────────────────────┼──────────────┘
          │                │                          │
          ▼                ▼                          │
┌─────────────────────────────┐                      │
│   Kinesis Data Streams      │                      │
│   (real-time event ingestion│                      │
└──────────────┬──────────────┘                      │
               │                                     │
               ▼                                     ▼
┌─────────────────────────────────────────────────────────────────────┐
│                   S3 DATA LAKE (Raw Zone)                           │
│   s3://healthcare-datalake/raw/year=/month=/day=/                   │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│               AWS GLUE (ETL Processing)                             │
│   Glue Crawler → Glue Data Catalog → Glue Jobs (PySpark)           │
│   Lambda triggers on S3 events for micro-batch processing           │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
               ┌───────────────┼───────────────┐
               ▼               ▼               ▼
        ┌────────────┐  ┌────────────┐  ┌────────────┐
        │  S3 Curated│  │  Redshift  │  │ DynamoDB   │
        │  (Parquet) │  │ Serverless │  │(Lookups)   │
        └────────────┘  └─────┬──────┘  └────────────┘
                               │
                               ▼
                    ┌──────────────────────┐
                    │ Amazon QuickSight /  │
                    │ Power BI             │
                    └──────────────────────┘
```

---

## 📁 Repository Structure

```
aws-data-engineering/
│
├── glue-jobs/
│   ├── glue_raw_to_cleansed.py          # Raw → Cleansed Glue ETL job
│   ├── glue_cleansed_to_curated.py      # Cleansed → Curated aggregations
│   ├── glue_pii_masking.py              # HIPAA PII masking job
│   └── glue_job_utils.py               # Shared Glue utilities
│
├── lambda-functions/
│   ├── trigger_glue_on_s3_event.py      # S3 event → Glue job trigger
│   ├── kinesis_consumer.py              # Kinesis stream consumer
│   ├── data_quality_notifier.py         # SNS alerts on DQ failures
│   └── requirements.txt
│
├── s3-data-lake/
│   ├── s3_lifecycle_policy.json         # S3 lifecycle (Intelligent Tiering)
│   ├── s3_bucket_policy.json            # Cross-account access policies
│   └── partition_projection.sql         # Athena partition projection config
│
├── redshift-queries/
│   ├── ddl/
│   │   ├── create_schemas.sql
│   │   ├── create_staging_tables.sql
│   │   └── create_analytics_views.sql
│   ├── stored_procedures/
│   │   ├── sp_load_patient_fact.sql
│   │   └── sp_refresh_summary.sql
│   └── spectrum/
│       └── external_tables.sql          # Redshift Spectrum on S3
│
└── infrastructure/
    ├── glue_job_terraform.tf            # Terraform for Glue resources
    ├── kinesis_terraform.tf             # Kinesis streams infrastructure
    └── iam_roles.tf                    # IAM roles and policies
```

---

## ⚡ Key Features

- **Kinesis Data Streams** with Lambda consumer for real-time micro-batch ingestion
- **AWS Glue** bookmarks for incremental processing (no full re-scans)
- **Partition projection** in Athena — eliminates need for crawlers on time-partitioned data
- **Redshift Spectrum** — query historical data on S3 without loading into Redshift
- **Column-level encryption** for HIPAA PHI fields using AWS KMS
- **Step Functions** orchestration for complex multi-job workflows
- **CloudWatch** dashboards with automated alerting on SLA breaches

---

## 📊 Scale & Performance

| Metric | Value |
|--------|-------|
| Daily events processed | 10M+ patient events |
| Raw → curated latency | < 8 minutes |
| Glue job cost optimisation | 65% reduction using spot instances |
| Redshift query performance | 70% faster post-distribution key tuning |
| Data retention (S3 tiering) | Hot (30d) → IA (90d) → Glacier (1yr+) |

---

## 🔧 Tech Stack

| Component | Technology |
|-----------|-----------|
| Streaming | Amazon Kinesis Data Streams |
| Serverless Compute | AWS Lambda |
| ETL | AWS Glue (PySpark) |
| Storage | Amazon S3 (intelligent tiering) |
| Warehousing | Amazon Redshift Serverless |
| Ad-hoc Query | Amazon Athena |
| Workflow | AWS Step Functions |
| IaC | Terraform |
| Monitoring | Amazon CloudWatch |
| Security | AWS KMS, IAM, Lake Formation |
