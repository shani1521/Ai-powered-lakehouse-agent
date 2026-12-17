from datetime import datetime, timezone

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(
    dag_id="iceberg_hdfs_integration_test",
    description="Test Airflow orchestration of Spark, Iceberg, and HDFS",
    start_date=datetime(2026, 12, 15, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["spark", "iceberg", "hdfs", "integration"],
) as dag:

    run_iceberg_hdfs_test = SparkSubmitOperator(
        task_id="run_iceberg_hdfs_test",
        conn_id="spark_default",
        application="/opt/airflow/jobs/iceberg_hdfs_smoke_test.py",
        name="Airflow-Iceberg-HDFS-Integration-Test",
        deploy_mode="client",
        verbose=True,
        conf={
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.driver.port": "7078",
            "spark.blockManager.port": "7079",
            "spark.executor.cores": "1",
            "spark.executor.instances": "1",
            "spark.executor.memory": "1g",
            "spark.hadoop.dfs.client.use.datanode.hostname": "true",
            "spark.sql.extensions": (
                "org.apache.iceberg.spark.extensions."
                "IcebergSparkSessionExtensions"
            ),
            "spark.sql.catalog.lakehouse": (
                "org.apache.iceberg.spark.SparkCatalog"
            ),
            "spark.sql.catalog.lakehouse.type": "hadoop",
            "spark.sql.catalog.lakehouse.warehouse": (
                "hdfs://host.docker.internal:9000/lakehouse/warehouse"
            ),
        },
    )
