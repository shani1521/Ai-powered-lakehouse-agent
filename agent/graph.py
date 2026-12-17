from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.memory import MemorySaver

from agent.state import AgentState

from agent.nodes.inspection import inspection_node
from agent.nodes.profiling import profiling_node
from agent.nodes.quality import quality_node
from agent.nodes.interpretation import interpretation_node
from agent.nodes.generator import generator_node
from agent.nodes.planner import planner_node
from agent.nodes.validation import validation_node
from agent.nodes.approval import approval_node
from agent.nodes.reporting import reporting_node

from agent.tools.airflow_executor import execute_via_airflow


def check_error(state: AgentState) -> str:
    if state.get("error"):
        return "stop"
    return "continue"


def check_approval(state: AgentState) -> str:
    if state.get("approval") is True:
        return "execute"
    return "stop"


def execution_node(state: AgentState) -> dict:
    inspection = state.get("inspection", {})

    result = execute_via_airflow(
        input_path=state.get(
            "file_path",
            "data/input/customers.csv",
        ),
        specification=state.get("pipeline_spec", {}),
        approved=state.get("approval", False),
        inspected_path=inspection.get("file_path"),
        inspected_sha256=inspection.get("sha256"),
    )

    return {"execution": result}


def build_agent():
    graph = StateGraph(AgentState)

    graph.add_node("inspection", inspection_node)
    graph.add_node("profiling", profiling_node)
    graph.add_node("quality", quality_node)
    graph.add_node("interpretation", interpretation_node)
    graph.add_node("generator", generator_node)
    graph.add_node("planner", planner_node)
    graph.add_node("validation", validation_node)
    graph.add_node("approval", approval_node)
    graph.add_node("execution", execution_node)
    graph.add_node("reporting", reporting_node)

    graph.add_edge(START, "inspection")

    graph.add_conditional_edges(
        "inspection",
        check_error,
        {"continue": "profiling", "stop": END},
    )

    graph.add_conditional_edges(
        "profiling",
        check_error,
        {"continue": "quality", "stop": END},
    )

    graph.add_conditional_edges(
        "quality",
        check_error,
        {"continue": "interpretation", "stop": END},
    )

    graph.add_conditional_edges(
        "interpretation",
        check_error,
        {"continue": "generator", "stop": END},
    )

    graph.add_conditional_edges(
        "generator",
        check_error,
        {"continue": "planner", "stop": END},
    )

    graph.add_conditional_edges(
        "planner",
        check_error,
        {"continue": "validation", "stop": END},
    )

    graph.add_conditional_edges(
        "validation",
        check_error,
        {"continue": "approval", "stop": END},
    )

    graph.add_conditional_edges(
        "approval",
        check_approval,
        {"execute": "execution", "stop": END},
    )

    graph.add_edge("execution", "reporting")
    graph.add_edge("reporting", END)

    return graph.compile(checkpointer=MemorySaver())
