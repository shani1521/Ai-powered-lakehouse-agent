import json
import unittest
from unittest.mock import patch

from agent.tools.airflow_executor import execute_via_airflow
from agent.tools.airflow_executor import _extract_data_quality_report

VALID_SPEC = {
    "pipeline_name": "generic_employee_pipeline",
    "input_file": "employees.csv",
    "source_format": "csv",
    "layers": {
        "bronze": {"operations": ["read_csv", "write_bronze"]},
        "silver": {"operations": ["remove_duplicates", "write_silver"]},
        "gold": {
            "operations": [
                {
                    "name": "aggregate_data",
                    "parameters": {
                        "group_by_columns": ["department"],
                        "aggregations": {
                            "total_employees": {
                                "column": "employee_id",
                                "function": "count",
                            }
                        },
                    },
                },
                "write_gold",
            ]
        },
    },
}


class TestAirflowExecutor(unittest.TestCase):

    def setUp(self):
        self.common_args = {
            "input_path": "employees.csv",
            "specification": VALID_SPEC,
            "approved": True,
            "inspected_path": "employees.csv",
            "inspected_sha256": "a" * 64,
            "timeout_seconds": 10,
            "poll_interval": 0,
        }

        self.staging_result = {
            "status": "SUCCESS",
            "hdfs_path": (
                "hdfs://10.5.16.50:9000/"
                "lakehouse/staging/agent_runs/test/employees.csv"
            ),
            "sha256": "a" * 64,
        }

    @patch("agent.tools.airflow_executor.stage_input_file")
    def test_execution_without_approval_is_blocked(self, stage):
        args = dict(self.common_args)
        args["approved"] = False

        result = execute_via_airflow(**args)

        self.assertEqual(result["status"], "BLOCKED")
        stage.assert_not_called()
        print("PASS: Execution without approval is blocked.")

    @patch("agent.tools.airflow_executor.stage_input_file")
    def test_missing_inspection_is_blocked(self, stage):
        args = dict(self.common_args)
        args["inspected_sha256"] = None

        result = execute_via_airflow(**args)

        self.assertEqual(result["status"], "BLOCKED")
        stage.assert_not_called()
        print("PASS: Missing inspection details are blocked.")

    @patch("agent.tools.airflow_executor.stage_input_file")
    def test_invalid_specification_is_blocked(self, stage):
        args = dict(self.common_args)
        args["specification"] = {}

        result = execute_via_airflow(**args)

        self.assertEqual(result["status"], "BLOCKED")
        stage.assert_not_called()
        print("PASS: Invalid pipeline specifications are blocked.")

    @patch("agent.tools.airflow_executor.AirflowClient")
    @patch("agent.tools.airflow_executor.stage_input_file")
    def test_successful_airflow_execution(self, stage, client_class):
        stage.return_value = self.staging_result

        client = client_class.return_value
        client.get_dag_run.return_value = {"state": "success"}

        snapshot_verification = {
            layer: {
                "verified": True,
                "snapshot_id": f"snapshot_{layer}",
                "committed_at": "2026-12-16 22:00:00",
            }
            for layer in ("bronze", "silver", "gold")
        }

        spark_result = {
            "status": "SUCCESS",
            "run_id": "test_run",
            "dataset_name": "employees",
            "input_path": self.staging_result["hdfs_path"],
            "input_sha256": self.staging_result["sha256"],
            "bronze_table": "lakehouse.default.bronze_employees_test",
            "silver_table": "lakehouse.default.silver_employees_test",
            "gold_table": "lakehouse.default.gold_employees_test",
            "data_quality_report": None,
            "snapshot_verified": True,
            "snapshot_verification": snapshot_verification,
        }

        client.get_task_logs.return_value = {
            "content": [
                {"event": ("LAKEHOUSE_PIPELINE_RESULT=" + json.dumps(spark_result))}
            ]
        }

        result = execute_via_airflow(**self.common_args)

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["airflow_state"], "success")
        self.assertEqual(result["dag_id"], "lakehouse_agent_pipeline")
        self.assertEqual(result["bronze_path"], spark_result["bronze_table"])
        self.assertEqual(result["silver_path"], spark_result["silver_table"])
        self.assertEqual(result["gold_path"], spark_result["gold_table"])
        self.assertTrue(result["input_integrity_verified"])
        self.assertTrue(result["snapshot_verified"])
        self.assertEqual(
            result["snapshot_verification"],
            snapshot_verification,
        )
        self.assertIsNotNone(result["duration_seconds"])
        client.trigger_dag.assert_called_once()
        client.get_task_logs.assert_called_once()
        print("PASS: Airflow, Spark and Iceberg snapshot verification handled.")

    @patch("agent.tools.airflow_executor.AirflowClient")
    @patch("agent.tools.airflow_executor.stage_input_file")
    def test_failed_airflow_execution(self, stage, client_class):
        stage.return_value = self.staging_result

        client = client_class.return_value
        client.get_dag_run.return_value = {"state": "failed"}

        result = execute_via_airflow(**self.common_args)

        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(result["airflow_state"], "failed")

        print("PASS: Failed Airflow execution is handled.")

    @patch("agent.tools.airflow_executor.time.sleep")
    @patch("agent.tools.airflow_executor.time.monotonic")
    @patch("agent.tools.airflow_executor.AirflowClient")
    @patch("agent.tools.airflow_executor.stage_input_file")
    def test_airflow_timeout(
        self,
        stage,
        client_class,
        monotonic,
        sleep,
    ):
        stage.return_value = self.staging_result

        client = client_class.return_value
        client.get_dag_run.return_value = {"state": "running"}

        monotonic.side_effect = [0, 0, 11]

        result = execute_via_airflow(**self.common_args)

        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(result["airflow_state"], "timeout")

        print("PASS: Airflow timeout is handled.")


class TestDataQualityLogExtraction(unittest.TestCase):

    def test_extract_valid_data_quality_report(self):
        expected = {
            "status": "PASSED",
            "total_rows": 7,
            "valid_rows": 4,
            "rejected_rows": 3,
            "rejected_percentage": 42.86,
        }

        response = {
            "content": [
                "Spark job started",
                "Processing Bronze layer",
                "LAKEHOUSE_DATA_QUALITY_RESULT=" + json.dumps(expected),
                "Processing completed",
            ]
        }

        result = _extract_data_quality_report(response)

        self.assertEqual(result, expected)

    def test_missing_quality_report_returns_none(self):
        response = {
            "content": [
                "Spark job started",
                "Processing completed",
            ]
        }

        self.assertIsNone(_extract_data_quality_report(response))

    def test_invalid_quality_json_returns_none(self):
        response = {"content": ["LAKEHOUSE_DATA_QUALITY_RESULT={invalid-json}"]}

        self.assertIsNone(_extract_data_quality_report(response))

    def test_extract_report_from_airflow_structured_logs(self):
        expected = {
            "status": "FAILED",
            "total_rows": 7,
            "valid_rows": 4,
            "rejected_rows": 3,
            "rejected_percentage": 42.86,
        }

        response = {
            "content": [
                {"event": "Spark job started"},
                {
                    "event": "LAKEHOUSE_DATA_QUALITY_RESULT=" + json.dumps(expected),
                    "level": "info",
                },
                {"event": "Spark job failed"},
            ]
        }

        result = _extract_data_quality_report(response)

        self.assertEqual(result, expected)


if __name__ == "__main__":
    print("========== AIRFLOW COORDINATOR TESTS ==========")
    unittest.main(verbosity=2)
