# PlaySynapse: AWS-Native Sports Analytics Platform

**Video Demo:** [https://youtu.be/yp8N_ug8NPM](https://youtu.be/yp8N_ug8NPM)

> **Master's Thesis — Master's in Big Data & Data Engineering**
> **Author:** Óscar Rico Rodríguez
> **Supervisors:** Jorge Centeno and Alberto González
> **Date:** February 2026

## 📄 Overview

**PlaySynapse** is an AWS-native Lakehouse & Streaming platform designed to unify historical NBA analytics with real-time AI commentary.

The exact same Python codebase and Terraform infrastructure run **100% locally on LocalStack Community + Docker** and **in production on AWS**:

- **Storage & Table Format:** Amazon S3 Medallion Lakehouse (**Bronze / Silver / Gold**) in **Delta Lake** format (with DynamoDB concurrency locking on AWS), queried via **Polars**.
- **Real-Time Streaming:** **Amazon Kinesis Data Streams** (`nba-live-events` → `nba-gold-events`) processed by a standalone **ECS Fargate / AWS Lambda** worker (`stream_processor/`).
- **Batch Orchestration:** **Apache Airflow** TaskFlow DAGs (`airflow/dags/`), compatible with **Amazon MWAA**.
- **Generative AI Commentary:** Dual provider adapter supporting **Groq (Llama 3)** locally and **Amazon Bedrock** on AWS.
- **Infrastructure as Code:** **Terraform** (`terraform/`) with switchable `localstack` and `aws` profiles.

## 🛠️ System Architecture

```mermaid
graph TD
    A[Simulator / Live NBA CDN Poller] -->|PutRecord| B(Kinesis: nba-live-events)
    B -->|ECS Worker / AWS Lambda| C{Stream Processor}
    C -->|Archive Raw JSONL| D[(S3 Bronze)]
    C -->|PutRecords + AI Prompt| E(Kinesis: nba-gold-events)
    E -->|Consumer| F[NBA Live App: Gradio]
    F -->|Narrative Generation| G[Groq LLM / Amazon Bedrock]

    H[NBA Stats & CDN API] -->|Airflow / MWAA Batch DAGs| I{Polars + Delta Lake}
    I -->|Write Medallion Tables| J[(S3: Bronze / Silver / Gold)]
    J -->|Query| K[NBA Dashboard: Streamlit]
```

## 🏗️ Project Structure

- **`playsynapse/`**: Shared domain package (S3/LocalStack helpers, Delta Lake Bronze/Silver/Gold writers, schemas, NBA connectors, AI prompt builder).
- **`stream_processor/`**: Standalone Kinesis consumer (`processor.py` for ECS/Docker, `lambda_handler.py` for AWS Lambda).
- **`airflow/`**: MWAA-compatible TaskFlow DAGs (`nba_pbp_daily`, `nba_pbp_backfill`, `nba_players_master`, `nba_teams_master`).
- **`nba_live_app/`**: Gradio live broadcast UI consuming `nba-gold-events` from Kinesis with Groq / Bedrock commentary.
- **`nba_dashboard/`**: Streamlit analytical dashboard querying Gold Delta tables on S3.
- **`aws_console/`**: Self-hosted read-only AWS/LocalStack inspector (S3, Kinesis, DynamoDB, IAM).
- **`terraform/`**: IaC provisioning S3 buckets, Kinesis streams, DynamoDB lock table, IAM roles, MWAA, and ECS Fargate (`profiles/localstack.tfvars` and `profiles/aws.tfvars`).
- **`realtime_simulator.py`**: Kinesis producer supporting both historical game replay and `--live` NBA CDN polling.

## 🚀 Quick Start (LocalStack + Terraform)

### 1. Configure environment

```bash
cp .env.example .env
# Edit .env and set GROQ_API_KEY (unless using LLM_PROVIDER=bedrock on AWS)
```

### 2. Start LocalStack and provision AWS resources with Terraform

```bash
docker compose up -d localstack
terraform -chdir=terraform init
terraform -chdir=terraform apply -var-file=profiles/localstack.tfvars -auto-approve
```

### 3. Start the full local stack

```bash
docker compose up -d
```

Available local services:

- **LocalStack Gateway:** `http://localhost:4566`
- **Airflow UI:** `http://localhost:8080`
- **NBA Live App (Gradio):** `http://localhost:7860`
- **NBA Dashboard (Streamlit):** `http://localhost:8501`
- **AWS / LocalStack Console (Streamlit):** `http://localhost:8502`

### 4. Stream NBA events into Kinesis

```bash
pip install -r requirements.txt
# Replay a historical game at 2x speed:
python realtime_simulator.py --game-id 0022300650 --speed 2

# Or poll live NBA games in real time (ETag-cached):
python realtime_simulator.py --live --poll-interval 10
```

## ☁️ Deploying to Real AWS

1. Edit `terraform/profiles/aws.tfvars` with your `vpc_id` and `private_subnet_ids` (for MWAA) and set a globally unique `bucket_prefix`.
2. Provision AWS resources:
   ```bash
   terraform -chdir=terraform apply -var-file=profiles/aws.tfvars
   ```
3. Build and push the Docker images (`stream_processor`, `nba_live_app`, `nba_dashboard`) to the ECR repositories created by Terraform.
4. Sync `airflow/dags/` (and packaged `playsynapse`) to the MWAA DAGs bucket.
5. On AWS, leave `AWS_ENDPOINT_URL` unset so `boto3` and `deltalake` use standard AWS endpoints and IAM task roles, and set `DELTA_LOCK_TABLE` to the provisioned DynamoDB table name.

## 📊 Tech Stack

| Component | Local (Docker / LocalStack) | AWS Production |
| :--- | :--- | :--- |
| **Storage** | LocalStack S3 | Amazon S3 |
| **Table Format** | Delta Lake (`deltalake` + Polars) | Delta Lake on S3 + DynamoDB Lock |
| **Streaming** | LocalStack Kinesis | Amazon Kinesis Data Streams |
| **Stream Compute** | Python Worker (`stream_processor`) | ECS Fargate / AWS Lambda |
| **Batch Orchestrator** | Apache Airflow (`standalone`) | Amazon MWAA |
| **GenAI** | Groq (`llama-3.1-8b-instant`) | Amazon Bedrock (`Llama 3`) |
| **Frontends** | Gradio & Streamlit | ECS Fargate / App Runner |
| **IaC** | Terraform (`localstack.tfvars`) | Terraform (`aws.tfvars`) |
