"""
主图工作流编排
"""
from langgraph.graph import StateGraph, END
from graphs.state import (
    GlobalState,
    GraphInput,
    GraphOutput
)
from graphs.nodes.feature_design_node import feature_design_node
from graphs.nodes.mcp_stitch_node import mcp_stitch_node
from graphs.nodes.confirm_gate_node import confirm_gate_node


# 创建状态图
builder = StateGraph(
    GlobalState,
    input_schema=GraphInput,
    output_schema=GraphOutput
)

# 添加节点
builder.add_node(
    "feature_design",
    feature_design_node,
    metadata={
        "type": "agent",
        "llm_cfg": "config/feature_design_llm_cfg.json"
    }
)

builder.add_node(
    "mcp_stitch",
    mcp_stitch_node
)

builder.add_node(
    "confirm_gate",
    confirm_gate_node
)

# 设置入口点
builder.set_entry_point("feature_design")

# 添加边
def _route_after_design(state: GlobalState) -> str:
    return "mcp_stitch" if getattr(state, "confirmed", False) else "confirm_gate"

builder.add_conditional_edges(
    "feature_design",
    _route_after_design,
    {
        "mcp_stitch": "mcp_stitch",
        "confirm_gate": "confirm_gate",
    },
)
builder.add_edge("mcp_stitch", END)
builder.add_edge("confirm_gate", END)

# 编译图
main_graph = builder.compile()
