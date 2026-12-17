from agent.nodes.reporting import reporting_node


def test_success_report():
    result = reporting_node(
        {
            "execution": {
                "status": "SUCCESS",
                "message": "Pipeline completed.",
                "run_id": "test-run-123",
                "dag_id": "lakehouse_agent_pipeline",
                "dag_run_id": "manual__test-run-123",
                "airflow_state": "success",
                "input_path": "hdfs://localhost:9000/input/customers.csv",
                "input_sha256": "a" * 64,
                "input_integrity_verified": True,
                "bronze_path": "bronze",
                "silver_path": "silver",
                "gold_path": "gold",
                "duration_seconds": 12.5,
                "snapshot_verified": None,
                "execution_log_reference": "/api/v2/dags/test/logs/1",
                "data_quality_report": {
                    "status": "PASSED",
                    "total_rows": 5,
                },
            }
        }
    )

    report = result["final_report"]

    assert report["status"] == "SUCCESS"
    assert report["run_id"] == "test-run-123"
    assert report["gold_path"] == "gold"
    assert report["gold_table"] == "gold"
    assert report["input_integrity_verified"] is True
    assert report["input_sha256"] == "a" * 64
    assert report["duration_seconds"] == 12.5
    assert report["snapshot_verified"] is None
    assert report["execution_log_reference"] == "/api/v2/dags/test/logs/1"
    assert report["data_quality_report"]["status"] == "PASSED"


def test_failed_report():
    result = reporting_node(
        {
            "execution": {
                "status": "FAILED",
                "message": "Simulated failure",
            }
        }
    )

    assert result["final_report"]["status"] == "FAILED"
    assert "failed" in result["final_report"]["summary"].lower()


def test_blocked_report():
    result = reporting_node(
        {
            "execution": {
                "status": "BLOCKED",
                "message": "Approval required",
            }
        }
    )

    assert result["final_report"]["status"] == "BLOCKED"


def test_unknown_report():
    result = reporting_node({"execution": {}})

    assert result["final_report"]["status"] == "UNKNOWN"


def test_reporting_handles_invalid_execution_state():
    result = reporting_node({"execution": None})

    assert result["final_report"]["status"] == "UNKNOWN"


if __name__ == "__main__":
    tests = [
        test_success_report,
        test_failed_report,
        test_blocked_report,
        test_unknown_report,
        test_reporting_handles_invalid_execution_state,
    ]

    for test in tests:
        test()
        print(f"PASSED: {test.__name__}")

    print("\nALL REPORTING TESTS PASSED")
