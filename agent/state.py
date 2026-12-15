from typing import TypedDict


class AgentState(TypedDict, total=False):

    user_request: str
    file_path: str

    inspection: dict
    profiling: dict
    quality: dict

    plan: dict

    pipeline_spec: dict
    pipeline_validation: dict

    approval: bool
    execution: dict

    final_report: dict

    error: str
