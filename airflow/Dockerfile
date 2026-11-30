FROM apache/airflow:3.4.0-python3.12

# Install only the SSH provider: Spark/Hadoop execute on the remote EC2 host,
# not inside the Airflow control-plane container.
RUN pip install --no-cache-dir \
    apache-airflow-providers-ssh \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt
