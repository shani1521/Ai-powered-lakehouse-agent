from agent.nodes.reporting import reporting_node


def test_success_report():
    result = reporting_node(
        {
            "execution": {
                "status": "SUCCESS",
                "message": "Pipeline completed.",
                "run_id": "test-run-123",
                "bronze_path": "bronze",
                "silver_path": "silver",
                "gold_path": "gold",
                "manifest_path": "manifest.json",
            }
        }
    )

    report = result["final_report"]

    assert report["status"] == "SUCCESS"
    assert report["run_id"] == "test-run-123"
    assert report["gold_path"] == "gold"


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


if __name__ == "__main__":

    tests = [
        test_success_report,
        test_failed_report,
        test_blocked_report,
        test_unknown_report,
    ]

    for test in tests:
        try:
            test()
            print(f"PASSED: {test.__name__}")
        except Exception as error:
            print(f"FAILED: {test.__name__}: {error}")
            raise

    print("\nALL REPORTING TESTS PASSED")
