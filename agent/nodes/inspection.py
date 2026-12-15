from agent.state import AgentState
from agent.tools.inspect_tool import inspect_dataset


def inspection_node(state: AgentState) -> dict:
    """
    Inspect the input dataset and store its canonical absolute path.
    """

    file_path = state.get("file_path", "data/input/customers.csv")

    result = inspect_dataset(file_path)

    if result.get("status") != "SUCCESS":
        return {
            "inspection": result,
            "error": result.get("message", "Dataset inspection failed."),
        }

    inspected_path = result.get("file_path")

    if not inspected_path:
        return {
            "inspection": result,
            "error": "Inspection did not return a resolved file path.",
        }

    return {
        "file_path": inspected_path,
        "inspection": result,
    }
