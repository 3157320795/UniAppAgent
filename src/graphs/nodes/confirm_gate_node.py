"""
确认闸门节点：未确认时直接返回文档，让用户确认后再提交 Stitch。
"""
import os
import re
from pathlib import Path

from langchain_core.runnables import RunnableConfig
from langgraph.runtime import Runtime
from coze_coding_utils.runtime_ctx.context import Context
from graphs.state import GlobalState


def confirm_gate_node(state: GlobalState, config: RunnableConfig, runtime: Runtime[Context]) -> GlobalState:
    ctx = runtime.context

    # 生成文档落盘到 assets/ 下，方便用户确认与复用
    workspace = os.getenv("COZE_WORKSPACE_PATH") or "."
    base_dir = Path(workspace) / "assets" / "function_docs"
    base_dir.mkdir(parents=True, exist_ok=True)

    run_id = getattr(ctx, "run_id", "") or "no-run-id"
    if not state.product_id:
        state.product_id = f"{(state.product_name or 'unnamed').strip()}__{run_id}".strip("_")
    safe_product_id = re.sub(r"[^0-9A-Za-z\u4e00-\u9fff._-]+", "_", state.product_id)[:120] or f"unnamed__{run_id}"
    out_path = base_dir / f"{safe_product_id}.md"

    try:
        out_path.write_text(state.product_info or "", encoding="utf-8")
        state.saved_files.append(str(out_path))
    except Exception as e:
        # 落盘失败不阻断主流程，但要在 message 中提示
        state.saved_files.append(f"(save_failed){out_path}")

    # 保留 product_info；提示用户携带 confirmed=true 再次调用
    state.success = False
    state.design_url = ""
    state.message = (
        f"已生成产品功能设计文档（product_info），并保存到：{str(out_path)}\n\n"
        "请你确认后再提交到 Stitch：将请求体中的 confirmed 设置为 true 重新调用 /run。\n"
        "可选：stitch_wait_seconds（默认300秒）、save_dir（默认assets/stitch）。"
    )
    return state

