"""
产品功能设计节点
"""
import os
import json
from pathlib import Path
from jinja2 import Template
from langchain_core.runnables import RunnableConfig
from langgraph.runtime import Runtime
from coze_coding_utils.runtime_ctx.context import Context
from coze_coding_dev_sdk import LLMClient
from langchain_core.messages import SystemMessage, HumanMessage
from graphs.state import FeatureDesignInput, FeatureDesignOutput


def feature_design_node(
    state: FeatureDesignInput,
    config: RunnableConfig,
    runtime: Runtime[Context]
) -> FeatureDesignOutput:
    """
    title: 产品功能设计
    desc: 根据产品名称使用大语言模型设计移动应用的核心功能
    integrations: 大语言模型
    """
    ctx = runtime.context
    product_id = f"{state.product_name}__{getattr(ctx, 'run_id', '')}".strip("_")
    
    # 读取 LLM 配置文件
    workspace_path = os.getenv("COZE_WORKSPACE_PATH")
    if not workspace_path:
        # 兼容未加载 .env 的场景：从当前文件路径反推项目根目录
        # feature_design_node.py 位于 src/graphs/nodes/ -> 项目根目录为 parents[3]
        try:
            workspace_path = str(Path(__file__).resolve().parents[3])
        except Exception:
            workspace_path = os.getcwd()

    cfg_file = os.path.join(workspace_path, config["metadata"]["llm_cfg"])
    with open(cfg_file, "r", encoding="utf-8") as fd:
        _cfg = json.load(fd)
    
    llm_config = _cfg.get("config", {})
    sp = _cfg.get("sp", "")
    up = _cfg.get("up", "")
    
    # 使用 Jinja2 渲染用户提示词
    up_tpl = Template(up)
    user_prompt = up_tpl.render({"product_name": state.product_name})
    
    # 初始化 LLM 客户端
    client = LLMClient(ctx=ctx)
    
    # 构建消息
    messages = [
        SystemMessage(content=sp),
        HumanMessage(content=user_prompt)
    ]
    
    # 调用 LLM
    response = client.invoke(
        messages=messages,
        model=llm_config.get("model", "doubao-seed-1-8-251228"),
        temperature=llm_config.get("temperature", 0.7),
        max_completion_tokens=llm_config.get("max_completion_tokens", 4096)
    )
    
    # 提取响应内容
    product_info = ""
    if isinstance(response.content, str):
        product_info = response.content.strip()
    elif isinstance(response.content, list):
        text_parts = []
        for item in response.content:
            if isinstance(item, dict) and item.get("type") == "text":
                text_parts.append(item.get("text", ""))
            elif isinstance(item, str):
                text_parts.append(item)
        product_info = " ".join(text_parts).strip()
    
    return FeatureDesignOutput(product_id=product_id, product_info=product_info)
