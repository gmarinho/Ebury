# Airflow + PostgreSQL Data Pipeline

## Architecture

- **Apache Airflow**: Orchestration and workflow management
- **dbt (data build tool)**: Data transformation and modeling
- **PostgreSQL** (2 instances):
  - `postgres`: Airflow metadata database (port 5432)
  - `postgres-dwh`: Data warehouse analytics and raw data (port 5433)
- **Docker Compose**: Container orchestration

### Design Overview

**Platform Setup**: The entire environment is containerized using Docker Compose, which includes Airflow, PostgreSQL databases, and necessary dependencies. The following considerations were taking on following best practices for governance:

**Access Control**:
- The raw data is isolated with a dedicated user with read and write permission to the `raw` schema only.
- The analytics user, which would need more access to run the dbt pipelines have read access only to the `raw` schema, and read and write access to the `analytics` schemas.
- Further users could be created for specific purposes, considering a RBAC approach to access the data warehouse schemas. My suggested approach would be creating users (roles as they're the same thing in Postgres) for each schema, as an example the for the RAW schema, two roles as `raw_w` and `raw_r` could be created and then both of them be assigned to the `loader` role. Same principle could apply to other analytics schemas, this way it's easier to create isolation, everyone receives `core_r` role, but only the marketing team receives `marketing_rw` role, and so on.


**Data Ingestion**:

A sample CSV file (`customer_transactions.csv`) is ingested into the `raw` schema of the `postgres-dwh` database using an Airflow DAG (`csv_to_postgres`). The DAG reads the CSV from local filesystem, and is already prepared to read from S3 if needed, then loading into PostgreSQL using COPY for efficiency and better performance.

Other methods were considered, such as using dlt (data load tool) or even a custom pipeline with duckdb. These methods would be prefered if some data processing is needed before loading the data, such as data validation, cleaning or transformation.

Also, the data is considered to be a snapshot, but the flag `_is_latest` can be used to keep only the latest version of each transaction. If CDC is needed, dbt snapshots can be created pointing to the source table, or `dlt` directly to create the CDC structure with the raw table.

The Airflow dag extracts the file and if it doesn't identify the destination table in the database, it reads the top 1000 rows of the CSV to infer the schema and create the table automatically, before loading the full data.

If the table already exists, it ingests the data directly with a COPY command, adding a `_loaded_timestamp` metadata column to identify when the data was ingested. So multiple copies are kept in the raw table for auditing purposes.

Once completed successfully, it triggers the dbt dag to start the transformation process downstream. This simulates an event-driven architecture, where data ingestion events trigger subsequent processing steps if needed. Other methods could be considered such as Airflow sensors or external triggers. In more complex cases with multiple data sources Airflow asset aware scheduling or even managing the pipeline with Step Functions could be considered.

**Data Transformation**:

A second Airflow DAG (`dbt_dag`) runs dbt commands to transform and model the ingested data. The dbt project is configured to connect to the `postgres-dwh` database and perform the necessary transformations. Following the dbt best practices, the models are organized into staging and marts layers, with macros for data cleaning and reusability.

**dbt Models**:
- **Staging Layer**: Raw data is cleaned and standardized. In this step, the data types are adjusted using custom dbt macros (`text_to_numeric` handles symbols and text within expected numeric columns and converts to the target numeric type, `text_to_date` detects and converts multiple date formats like YYYY-MM-DD and DD-MM-YYYY). These macros ensure reusability across models and safely handle data quality issues - when values cannot be converted, they return NULL. The project also uses `dbt_utils` and `dbt_expectations` packages for testing and common patterns.

- **Marts Layer**: Business logic is applied to create final tables for reporting. The following dimensional model was created:
   - **Fact Table**: `fact_customer_transactions` capturing transaction metrics.
   - **Dimension Tables**: `dim_customers`, `dim_products`, and `dim_dates` for detailed analysis.
   - The fact table fixes the remaining issues, such as missing values and flags data quality issues for further review.
   - The dimension tables get unique records for each entity, and create few extra attrbutes for better analysis, such as registration_date in customers and first_transaction_date and pricing in products. Usually the registration could be a fact itself, as it's an event that could be monitored, but due to the simplicity of the data, it was added as an attribute.

Other data modelling approach considered was the Entity Centric Modeling, which would create not actual facts and dimensions, but model the entities around the business process. For the given data, the entities identified would be Customers, Products, and Orders. Around these entities, metrics would be already created, as an example, for customers, it could be first purchase, total spent, average order value, products and so on. It's possible to derive this data from the dimensional model itself, as these entities related tables could be considered as OBT derived from a traditional star schema.

> **⚠️ SECURITY WARNING: LOCAL DEVELOPMENT ONLY**
>
> This repository contains a `.env` file with hardcoded passwords committed to version control. **THIS IS ONLY ACCEPTABLE BECAUSE THIS IS A LOCAL DEVELOPMENT EXAMPLE.**
>
> **NEVER commit passwords, API keys, or any sensitive credentials to version control in real projects.** Always use:
> - Environment variables set at runtime
> - Secret management systems (AWS Secrets Manager, HashiCorp Vault, etc.)
> - `.env` files that are properly gitignored
> - CI/CD platform secret stores (GitHub Secrets, GitLab CI/CD Variables, etc.)
>
> The credentials in this project are intentionally simple (e.g., `airflow`/`airflow`) for demonstration purposes only and should not be used in any production or shared environment.


## Project Structure

```
.
├── airflow/
│   ├── dags/                    # Airflow DAG definitions
│   │   └── csv_to_postgres.py ...
│   ├── logs/                    # Airflow execution logs
│   ├── plugins/                 # Custom Airflow plugins
│   └── requirements.txt         # Python dependencies
├── data/
│   └── customer_transactions.csv            # Sample CSV data
├── dbt/ebury_dbt
│   ├── macros/                  # dbt macros for data cleaning
│   ├── models/                  # dbt data models
│   └── dbt_project.yml          # dbt project configuration
│   └── packages.yml             # dbt packages configuration
└── profiles.yml                 # dbt profiles configuration
├── docker-compose.yml           # Docker services configuration
├── .env                         # Environment variables
└── README.md                    # This file
```



## Prerequisites

- Docker Desktop (or Docker Engine + Docker Compose)
- [uv](https://docs.astral.sh/uv/) (for Python environment management)

## Quick Start

### 1. Clone or download this repository

### 2. Set up Python environment (optional, for local development)

If you want to run dbt or Python scripts locally:

```bash
# Install uv if you haven't already
curl -LsSf https://astral.sh/uv/install.sh | sh

# Create and activate virtual environment with dependencies
uv sync

# Activate the virtual environment
source .venv/bin/activate
```

### 3. Start the services

```bash
docker-compose up -d
```

This will:
- Pull the required Docker images (first time only)
- Create and start all containers
- Initialize Airflow database
- Create an Airflow admin user

### 3. Wait for services to be ready

```bash
# Check container status
docker-compose ps

# Follow logs
docker-compose logs -f
```

Wait until you see "Airflow is ready" or similar messages.

### 4. Access Airflow UI

Open your browser and navigate to: http://localhost:8080

**Login credentials:**
- Username: `airflow`
- Password: `airflow`

### 5. Check Connections

The DWH PostgreSQL connection is automatically configured via environment variables:
- **Connection ID**: `postgres_dwh`

### 6. Run the DAG

1. In Airflow UI, go to **DAGs**
2. Find `csv_to_postgres` and `dbt_dag `
3. Toggle they to **ON** (unpause it)
4. Click the **▶** (play) button to trigger a manual run on the `csv_to_postgres` dag. The dbt data is executed automatically after the first one finishes successfully.
5. Monitor the execution in the **Graph** or **Grid** view


## Accessing PostgreSQL

Use any PostgreSQL client:
- **Host**: `localhost`
- **Port**: `5433`
- **Database**: `analytics`
- **User**: `analytics_user`
- **Password**: `analytics_password`
- **Schema**: `raw`

### Airflow Metadata DB (if needed)
- **Host**: `localhost`
- **Port**: `5432`
- **Database**: `airflow`
- **User**: `airflow`
- **Password**: `airflow`

## Development Workflow

### Git Workflow

This project follows a **trunk-based development** approach:

1. **Create a feature branch** from `master`:
   ```bash
   git checkout master
   git pull origin master
   git checkout -b feature-ticket-name
   ```
2. **Make your changes** and commit

3. **Push your branch** and **open a Pull Request**:
   ```bash
   git push origin feature-ticket-name
   ```

4. **After PR approval**, merge to `master`:
   - Merges to master trigger production deployments via Airflow

### dbt Development Workflow

The project is configured with three environments:
- **dev**: Developer-specific schema (manual local testing)
- **ci**: Automated validation schema (future CI/CD integration)
- **prod**: Production schema (deployed via Airflow)

#### Recommended Local Development Process

**1. Work in the dev environment:**

The dev target is the default, so all dbt commands run against the `dev` schema:

```bash
# Load environment variables from .env file (required for dbt profiles)
export $(grep -v '^#' .env | xargs)

cd dbt/ebury_dbt

# Install dbt dependencies
dbt deps --profiles-dir ../

# Test connection
dbt debug --profiles-dir ../

# Run your models
dbt run --profiles-dir ../

# Test your models
dbt test --profiles-dir ../
```

**2. Before opening a PR - Validate changes against modified models only:**

To ensure your changes work correctly and don't break existing models, follow these steps:

```bash
cd dbt/ebury_dbt

# Step 1: Compile master branch to get baseline state
git checkout master
dbt compile --profiles-dir ../ --target prod
mkdir -p ../../artifacts
cp target/manifest.json ../../artifacts/manifest.json
git checkout your-feature-branch

# Step 2: Recreate dev schema for a clean environment
# Connect to your local PostgreSQL and run:
``` sql
DROP SCHEMA IF EXISTS dev CASCADE;
DROP SCHEMA IF EXISTS dev CASCADE;
CREATE SCHEMA dev;
```
# Step 3: Build only modified models in CI environment
dbt build --profiles-dir ../ --target dev --select state:modified+1 --defer --state ../../artifacts
```

This approach:
- Compiles the production (master) state as a baseline
- Tests your changes in an isolated CI schema
- Only builds/tests models that changed and their immediate downstream dependencies (+1)
- Defers to production for unchanged upstream dependencies (faster testing)

**3. Open Pull Request:**

Once local validation passes, open your PR. The GitHub Actions pipeline will run code quality checks.

**4. After merge to master:**

The Airflow DAG will pick your code changes in the next scheduled run

#### Why This Workflow?

- **Isolation**: Dev and CI schemas prevent conflicts between developers and testing
- **Efficiency**: State-based selection (`state:modified+1`) allows building what changed and having a slim CI.
- **Safety**: Deferral to prod ensures unchanged dependencies aren't rebuilt and tested unnecessarily.
- **Production Control**: Airflow handles prod deployments with proper orchestration

### Future Enhancement: Automated CI Validation

The recommended dbt validation workflow described above is currently manual. In the future, this could be automated in GitHub Actions with a PostgreSQL service container to:

1. Compile master branch and save manifest
2. Drop/recreate CI schema
3. Run `dbt build -s state:modified+1 --defer` with CI target
4. On merge, deploy to prod with state-based selection

This isn't implemented yet since the current setup uses a local Airflow instance that GitHub Actions cannot access.

### Using uv for dependency management

**Adding new dependencies:**
```bash
# Add a new package
uv add <package-name>

# Add a development dependency
uv add --dev pytest

# Sync environment after pulling changes
uv sync
```

**Updating dependencies:**
```bash
# Update all dependencies
uv lock --upgrade

# Update specific package
uv lock --upgrade-package <package-name>
```

### Code Quality (Pre-commit Hooks)

Pre-commit hooks automatically lint and format code before commits:

```bash
# Install hooks (one-time)
source .venv/bin/activate
pre-commit install

# Hooks run automatically on git commit
git commit -m "your message"
```

**What's checked:**
- Python (Airflow): Ruff linter/formatter
- SQL (dbt): SQLFluff with PostgreSQL dialect
- dbt models: Description and documentation validation

### Continuous Integration

GitHub Actions CI pipeline runs on every push and pull request:

- **Code Quality** - Runs all pre-commit hooks (ruff, sqlfluff, dbt-checkpoint)

See [.github/workflows/ci.yml](.github/workflows/ci.yml) for configuration.

## Useful Commands

```bash
# Start services
docker-compose up -d

# Stop services
docker-compose down

# Stop and remove volumes (fresh start)
docker-compose down -v

# View logs
docker-compose logs -f

# View logs for specific service
docker-compose logs -f airflow-scheduler

# Restart a service
docker-compose restart airflow-webserver

# Access Airflow CLI
docker exec -it airflow-webserver airflow version

# Access PostgreSQL
docker exec -it ebury-postgres-dwh-1 psql -U analytics_user -d analytics
```

## Cleanup

To completely remove all containers, volumes, and data:

```bash
docker-compose down -v
```
