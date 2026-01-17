FROM apache/airflow:2.9.0-python3.11

# Switch to root to install system packages
USER root

# Install git for dbt deps
RUN apt-get update && apt-get install -y git && apt-get clean

# Switch back to airflow user
USER airflow

# Copy requirements file
COPY airflow/requirements.txt /requirements.txt

# Install Python packages
RUN pip install --no-cache-dir -r /requirements.txt
