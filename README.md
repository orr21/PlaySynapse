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
- **`stream_processor/`**: Standalone Kinesis consumer (`processor.py` for ECS/Docker, `lambda_handler.py` for AWS Lambda, `dlq.py` for the SQS dead-letter queue).
- **`airflow/`**: MWAA-compatible TaskFlow DAGs (`nba_pbp_daily`, `nba_pbp_backfill`, `nba_players_master`, `nba_teams_master`).
- **`nba_live_app/`**: Gradio live broadcast UI consuming `nba-gold-events` from Kinesis with Groq / Bedrock commentary.
- **`nba_dashboard/`**: Streamlit analytical dashboard querying Gold Delta tables on S3.
- **`api/`**: FastAPI data API over the Gold Delta tables plus a live Server-Sent Events feed from `nba-gold-events`, for dashboards and future apps.
- **`aws_console/`**: Self-hosted read-only AWS/LocalStack inspector (S3, Kinesis, SQS/DLQ, DynamoDB, IAM).
- **`scripts/`**: Operational helpers (`redrive_dlq.py`, `build_lambda.sh`).
- **`terraform/`**: IaC provisioning S3 buckets, Kinesis streams, SQS dead-letter queue, optional Lambda, DynamoDB lock table, IAM roles, MWAA, and ECS Fargate (`profiles/localstack.tfvars` and `profiles/aws.tfvars`).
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
- **Data API (FastAPI):** `http://localhost:8000` (interactive docs at `/docs`)

### 4. Stream NBA events into Kinesis

```bash
pip install -r requirements.txt
# Replay a historical game at 2x speed:
python realtime_simulator.py --game-id 0022300650 --speed 2

# Or poll live NBA games in real time (ETag-cached):
python realtime_simulator.py --live --poll-interval 10
```

### Dead-letter queue and re-drive

Events the stream processor cannot handle (undecodable records, enrichment errors, failed Bronze archive, gold records that Kinesis keeps rejecting) are sent to the SQS queue `<bucket_prefix>-stream-dlq-<environment>` (14-day retention; `playsynapse-stream-dlq-local` on LocalStack). Each message is a JSON envelope `{reason, error, stage (decode|archive|enrich|publish), source (ecs|lambda), failed_at, payload}`; oversized payloads are truncated and flagged with `payload_truncated`. If the DLQ itself is unavailable the processor logs loudly and keeps running. Configure it with `STREAM_DLQ_URL` or `STREAM_DLQ_NAME` (compose sets the name).

After fixing the cause, put the original events back on the raw stream (messages are deleted only after a successful put):

```bash
python scripts/redrive_dlq.py --dry-run            # inspect only
python scripts/redrive_dlq.py --max 500            # --stream defaults to $KINESIS_RAW_STREAM
```

### Data API

The `api` service exposes the lakehouse over HTTP (all routes under `/api/v1`, OpenAPI docs at `/docs`):

| Endpoint | Description |
|---|---|
| `GET /health`, `GET /health/ready` | Liveness / Gold table readiness (503 when unreachable) |
| `GET /seasons` | Available seasons (newest first) |
| `GET /seasons/{season}/games?date=&team=` | Games with final team scores |
| `GET /games/{game_id}/boxscore` | Player lines grouped by team |
| `GET /players/stats?season=&team=&search=&mode=game\|season&sort=&order=` | Game lines or season averages (paginated) |
| `GET /players/{player_id}?season=` | Season averages, per-team split and game log |
| `GET /teams?season=` | Team summary |
| `GET /leaders?season=&stat=&mode=` | Leaders for pts, reb, ast, stl, blk or plus_minus |
| `GET /live/games`, `GET /live/stream?game_id=` | Live games and an SSE feed of enriched events |

Configuration: `GOLD_DELTA_PATH`, `API_CORS_ORIGINS`, `API_CACHE_TTL_SECONDS`, `LIVE_CONSUMER_ENABLED`, `LIVE_BUFFER_SIZE`.

## ☁️ Deploying to Real AWS

1. Edit `terraform/profiles/aws.tfvars`: set a globally unique `bucket_prefix`, your `vpc_id`, two `private_subnet_ids` (MWAA), and for ECS the `ecs_subnet_ids`, `ecs_assign_public_ip` and `ecs_ingress_cidrs` (CIDRs allowed to reach the UIs on ports 7860/8501).
2. Provision AWS resources:
   ```bash
   terraform -chdir=terraform apply -var-file=profiles/aws.tfvars
   ```
3. Build and push the Docker images (`stream_processor`, `nba_live_app`, `nba_dashboard`) to the ECR repositories listed in the `ecr_repository_urls` output. Terraform creates one ECS Fargate service per image (desired count 1).
4. Sync `airflow/dags/` to `dags/` and the shared `playsynapse/` package to `dags/playsynapse/` in the MWAA DAGs bucket (`mwaa_dags_bucket_name` output). Terraform already uploads `airflow/requirements.txt` and a startup script that exports `S3_BRONZE_BUCKET`, `S3_SILVER_BUCKET`, `S3_GOLD_BUCKET`, `DELTA_LOCK_TABLE` and `AWS_REGION`, so no manual MWAA environment variables are needed.
5. **Optional: run the stream processor as a Lambda instead of ECS.** Build the package and enable it in `aws.tfvars` (`enable_lambda = true`):
   ```bash
   scripts/build_lambda.sh        # writes dist/stream_processor_lambda.zip (python3.12, manylinux x86_64)
   terraform -chdir=terraform apply -var-file=profiles/aws.tfvars
   ```
   Terraform then creates the function plus a Kinesis event source mapping (batch 100, partial batch responses, 3 retries, on-failure destination = the DLQ) and skips the ECS `stream_processor` service, so only one consumer reads the raw stream.
6. On AWS, leave `AWS_ENDPOINT_URL` unset so `boto3` and `deltalake` use standard AWS endpoints and IAM roles. The ECS task definitions already receive their bucket/stream names from Terraform.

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
