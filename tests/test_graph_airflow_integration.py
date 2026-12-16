import unittest
from unittest.mock import patch

from langgraph.types import Command

from agent.graph import build_agent


class TestGraphAirflowIntegration(unittest.TestCase):

    def test_approval_interrupt_and_airflow_execution(self):
        agent = build_agent()

        config = {"configurable": {"thread_id": "graph_airflow_integration_test"}}

        initial_state = {
            "file_path": "employees.csv",
            "inspection": {
                "file_path": "employees.csv",
                "sha256": "a" * 64,
            },
            "quality": {"quality_report": {"status": "PASSED"}},
            "pipeline_spec": {
                "pipeline_name": "integration_test",
                "layers": {
                    "bronze": {"operations": ["read_csv", "write_bronze"]},
                    "silver": {"operations": ["remove_duplicates", "write_silver"]},
                    "gold": {"operations": ["aggregate_data", "write_gold"]},
                },
            },
            "pipeline_validation": {
                "status": "PASSED",
                "errors": [],
            },
            "approval": False,
        }

        # Start immediately after successful validation.
        agent.update_state(
            config,
            initial_state,
            as_node="validation",
        )

        mock_execution_result = {
            "status": "SUCCESS",
            "message": "Mock Airflow execution completed.",
            "run_id": "agent_integration_test",
            "dag_id": "lakehouse_agent_pipeline",
            "dag_run_id": "manual__agent_integration_test",
            "airflow_state": "success",
            "input_path": "hdfs://example/employees.csv",
            "input_sha256": "a" * 64,
            "bronze_path": "lakehouse.default.bronze_test",
            "silver_path": "lakehouse.default.silver_test",
            "gold_path": "lakehouse.default.gold_test",
        }

        with patch(
            "agent.graph.execute_via_airflow",
            return_value=mock_execution_result,
        ) as mocked_execution:

            # The graph must pause at the approval node.
            agent.invoke(None, config=config)

            snapshot = agent.get_state(config)

            self.assertEqual(snapshot.next, ("approval",))
            mocked_execution.assert_not_called()

            print("PASS: Graph pauses for explicit approval.")

            # Resume the interrupted graph with approval.
            result = agent.invoke(
                Command(resume=True),
                config=config,
            )

            mocked_execution.assert_called_once()

            self.assertEqual(
                result["execution"]["status"],
                "SUCCESS",
            )

            self.assertEqual(
                result["final_report"]["status"],
                "SUCCESS",
            )

            self.assertEqual(
                result["final_report"]["dag_id"],
                "lakehouse_agent_pipeline",
            )

            self.assertEqual(
                result["final_report"]["gold_table"],
                "lakehouse.default.gold_test",
            )

            print("PASS: Approval resumes the graph.")
            print("PASS: Airflow coordinator is called after approval.")
            print("PASS: Final reporting node receives execution results.")

        print("LANGGRAPH AIRFLOW INTEGRATION TEST PASSED")


if __name__ == "__main__":
    print("========== LANGGRAPH AIRFLOW INTEGRATION ==========")
    unittest.main(verbosity=2)
