import argparse
import asyncio
import json
import threading
import traceback
import logging
import os
from typing import Any, Dict, Iterable, AsyncIterable, AsyncGenerator, Optional
import cozeloop
import uvicorn
import time
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse, JSONResponse
from pydantic import BaseModel, Field
from pathlib import Path
import glob
from dotenv import load_dotenv
import httpx
from langchain_core.runnables import RunnableConfig
from langgraph.graph import StateGraph, END
from langgraph.graph.state import CompiledStateGraph
from coze_coding_utils.runtime_ctx.context import new_context, Context
from coze_coding_utils.helper import graph_helper
from coze_coding_utils.log.node_log import LOG_FILE
from coze_coding_utils.log.write_log import setup_logging, request_context
from coze_coding_utils.log.config import LOG_LEVEL
from coze_coding_utils.error.classifier import ErrorClassifier, classify_error
from coze_coding_utils.helper.stream_runner import AgentStreamRunner, WorkflowStreamRunner,agent_stream_handler,workflow_stream_handler, RunOpt

from graphs.nodes.mcp_stitch_node import mcp_stitch_node, _extract_project_id_from_create_project_response
from graphs.state import McpStitchInput

# --- load .env by default (before any client init) ---
try:
    project_root = Path(__file__).resolve().parents[1]  # src/main.py -> project root
    env_path = project_root / ".env"
    if env_path.exists():
        load_dotenv(dotenv_path=env_path, override=False)
except Exception:
    # 不阻断启动；环境变量也可以通过外部注入
    pass

setup_logging(
    log_file=LOG_FILE,
    max_bytes=100 * 1024 * 1024, # 100MB
    backup_count=5,
    log_level=LOG_LEVEL,
    use_json_format=True,
    console_output=True
)

logger = logging.getLogger(__name__)
from coze_coding_utils.helper.agent_helper import to_stream_input
from coze_coding_utils.openai.handler import OpenAIChatHandler
from coze_coding_utils.log.parser import LangGraphParser
from coze_coding_utils.log.err_trace import extract_core_stack
from coze_coding_utils.log.loop_trace import init_run_config, init_agent_config


# 超时配置常量
TIMEOUT_SECONDS = 900  # 15分钟

class GraphService:
    def __init__(self):
        # 用于跟踪正在运行的任务（使用asyncio.Task）
        self.running_tasks: Dict[str, asyncio.Task] = {}
        # 错误分类器
        self.error_classifier = ErrorClassifier()
        # stream runner
        self._agent_stream_runner = AgentStreamRunner()
        self._workflow_stream_runner = WorkflowStreamRunner()
        self._graph = None
        self._graph_lock = threading.Lock()

    def _get_graph(self, ctx=Context):
        if graph_helper.is_agent_proj():
            return graph_helper.get_agent_instance("agents.agent", ctx)

        if self._graph is not None:
            return self._graph
        with self._graph_lock:
            if self._graph is not None:
                return self._graph
            self._graph = graph_helper.get_graph_instance("graphs.graph")
            return self._graph

    @staticmethod
    def _sse_event(data: Any, event_id: Any = None) -> str:
        id_line = f"id: {event_id}\n" if event_id else ""
        return f"{id_line}event: message\ndata: {json.dumps(data, ensure_ascii=False, default=str)}\n\n"

    def _get_stream_runner(self):
        if graph_helper.is_agent_proj():
            return self._agent_stream_runner
        else:
            return self._workflow_stream_runner

    # 流式运行（原始迭代器）：本地调用使用
    def stream(self, payload: Dict[str, Any], run_config: RunnableConfig, ctx=Context) -> Iterable[Any]:
        graph = self._get_graph(ctx)
        stream_runner = self._get_stream_runner()
        for chunk in stream_runner.stream(payload, graph, run_config, ctx):
            yield chunk

    # 同步运行：本地/HTTP 通用
    async def run(self, payload: Dict[str, Any], ctx=None) -> Dict[str, Any]:
        if ctx is None:
            ctx = new_context("run")

        run_id = ctx.run_id
        logger.info(f"Starting run with run_id: {run_id}")

        try:
            graph = self._get_graph(ctx)
            # custom tracer
            run_config = init_run_config(graph, ctx)
            run_config["configurable"] = {"thread_id": ctx.run_id}

            # 直接调用，LangGraph会在当前任务上下文中执行
            # 如果当前任务被取消，LangGraph的执行也会被取消
            return await graph.ainvoke(payload, config=run_config, context=ctx)

        except asyncio.CancelledError:
            logger.info(f"Run {run_id} was cancelled")
            return {"status": "cancelled", "run_id": run_id, "message": "Execution was cancelled"}
        except Exception as e:
            # 使用错误分类器分类错误
            err = self.error_classifier.classify(e, {"node_name": "run", "run_id": run_id})
            # 记录详细的错误信息和堆栈跟踪
            logger.error(
                f"Error in GraphService.run: [{err.code}] {err.message}\n"
                f"Category: {err.category.name}\n"
                f"Traceback:\n{extract_core_stack()}"
            )
            # 保留原始异常堆栈，便于上层返回真正的报错位置
            raise
        finally:
            # 清理任务记录
            self.running_tasks.pop(run_id, None)

    # 流式运行（SSE 格式化）：HTTP 路由使用
    async def stream_sse(self, payload: Dict[str, Any], ctx=None, run_opt: Optional[RunOpt] = None) -> AsyncGenerator[str, None]:
        if ctx is None:
            ctx = new_context(method="stream_sse")
        if run_opt is None:
            run_opt = RunOpt()

        run_id = ctx.run_id
        logger.info(f"Starting stream with run_id: {run_id}")
        graph = self._get_graph(ctx)
        if graph_helper.is_agent_proj():
            run_config = init_agent_config(graph, ctx)
        else:
            run_config = init_run_config(graph, ctx)  # vibeflow

        is_workflow = not graph_helper.is_agent_proj()

        try:
            async for chunk in self.astream(payload, graph, run_config=run_config, ctx=ctx, run_opt=run_opt):
                if is_workflow and isinstance(chunk, tuple):
                    event_id, data = chunk
                    yield self._sse_event(data, event_id)
                else:
                    yield self._sse_event(chunk)
        finally:
            # 清理任务记录
            self.running_tasks.pop(run_id, None)
            cozeloop.flush()

    # 取消执行 - 使用asyncio的标准方式
    def cancel_run(self, run_id: str, ctx: Optional[Context] = None) -> Dict[str, Any]:
        """
        取消指定run_id的执行

        使用asyncio.Task.cancel()来取消任务,这是标准的Python异步取消机制。
        LangGraph会在节点之间检查CancelledError,实现优雅的取消。
        """
        logger.info(f"Attempting to cancel run_id: {run_id}")

        # 查找对应的任务
        if run_id in self.running_tasks:
            task = self.running_tasks[run_id]
            if not task.done():
                # 使用asyncio的标准取消机制
                # 这会在下一个await点抛出CancelledError
                task.cancel()
                logger.info(f"Cancellation requested for run_id: {run_id}")
                return {
                    "status": "success",
                    "run_id": run_id,
                    "message": "Cancellation signal sent, task will be cancelled at next await point"
                }
            else:
                logger.info(f"Task already completed for run_id: {run_id}")
                return {
                    "status": "already_completed",
                    "run_id": run_id,
                    "message": "Task has already completed"
                }
        else:
            logger.warning(f"No active task found for run_id: {run_id}")
            return {
                "status": "not_found",
                "run_id": run_id,
                "message": "No active task found with this run_id. Task may have already completed or run_id is invalid."
            }

    # 运行指定节点：本地/HTTP 通用
    async def run_node(self, node_id: str, payload: Dict[str, Any], ctx=None) -> Any:
        if ctx is None or Context.run_id == "":
            ctx = new_context(method="node_run")

        _graph = self._get_graph()
        node_func, input_cls, output_cls = graph_helper.get_graph_node_func_with_inout(_graph.get_graph(), node_id)
        if node_func is None or input_cls is None:
            raise KeyError(f"node_id '{node_id}' not found")

        parser = LangGraphParser(_graph)
        metadata = parser.get_node_metadata(node_id) or {}

        _g = StateGraph(input_cls, input_schema=input_cls, output_schema=output_cls)
        _g.add_node("sn", node_func, metadata=metadata)
        _g.set_entry_point("sn")
        _g.add_edge("sn", END)
        _graph = _g.compile()

        run_config = init_run_config(_graph, ctx)
        return await _graph.ainvoke(payload, config=run_config)

    def graph_inout_schema(self) -> Any:
        if graph_helper.is_agent_proj():
            return {"input_schema": {}, "output_schema": {}}
        builder = getattr(self._get_graph(), 'builder', None)
        if builder is not None:
            input_cls = getattr(builder, 'input_schema', None) or self.graph.get_input_schema()
            output_cls = getattr(builder, 'output_schema', None) or self.graph.get_output_schema()
        else:
            logger.warning(f"No builder input schema found for graph_inout_schema, using graph input schema instead")
            input_cls = self.graph.get_input_schema()
            output_cls = self.graph.get_output_schema()

        return {
            "input_schema": input_cls.model_json_schema(), 
            "output_schema": output_cls.model_json_schema(),
            "code":0,
            "msg":""
        }

    async def astream(self, payload: Dict[str, Any], graph: CompiledStateGraph, run_config: RunnableConfig, ctx=Context, run_opt: Optional[RunOpt] = None) -> AsyncIterable[Any]:
        stream_runner = self._get_stream_runner()
        async for chunk in stream_runner.astream(payload, graph, run_config, ctx, run_opt):
            yield chunk


service = GraphService()
app = FastAPI()

# OpenAI 兼容接口处理器
openai_handler = OpenAIChatHandler(service)


HEADER_X_RUN_ID = "x-run-id"


class SubmitByIdRequest(BaseModel):
    api_key: str = Field(default="", description="Google Stitch API Key（可选）")
    stitch_wait_seconds: int = Field(default=300, description="提交后等待多少秒再拉取资源（默认 300 秒）")
    save_dir: str = Field(default="assets/stitch", description="保存生成资源的本地目录（相对工作区）")
    verbose: bool = Field(default=False, description="是否返回详细调试信息（默认 false，仅返回 success 与 product_id）")

class FetchStitchAssetsRequest(BaseModel):
    api_key: str = Field(default="", description="Google Stitch API Key（可选）")
    project_id: str = Field(..., description="Stitch 项目 ID（不带 projects/ 前缀）")
    save_dir: str = Field(default="assets/stitch", description="保存生成资源的本地目录（相对工作区）")
    prefer_screen_name: str = Field(default="", description="优先匹配的 screen resource name，如 projects/{p}/screens/{s}")
    wait_seconds: int = Field(default=0, description="当项目尚未返回 screens 时，轮询等待的秒数（默认 0：不等待）")
    poll_interval_seconds: int = Field(default=10, description="轮询间隔秒数（默认 10）")


class GetStitchProjectRequest(BaseModel):
    api_key: str = Field(default="", description="Google Stitch API Key（可选）")

def _get_stitch_api_key(explicit: str) -> str:
    if explicit and explicit != "YOUR-API-KEY":
        return explicit
    return os.getenv("GOOGLE_STITCH_API_KEY", "")

def _stitch_mcp_tools_call(*, api_key: str, tool_name: str, arguments: Dict[str, Any], rpc_id: str) -> Dict[str, Any]:
    url = "https://stitch.googleapis.com/mcp"
    headers = {
        "X-Goog-Api-Key": api_key,
        "Content-Type": "application/json",
        # 减少中间层缓存导致的旧结果问题
        "Cache-Control": "no-cache, no-store, max-age=0",
        "Pragma": "no-cache",
    }
    payload = {"jsonrpc": "2.0", "id": rpc_id, "method": "tools/call", "params": {"name": tool_name, "arguments": arguments}}
    with httpx.Client(timeout=httpx.Timeout(connect=20.0, read=120.0, write=30.0, pool=10.0)) as c:
        r = c.post(url, headers=headers, json=payload)
        try:
            data = r.json()
        except Exception:
            data = {"raw_text": r.text}
        data["_http_status"] = r.status_code
        return data

def _stitch_result_structured(resp: Dict[str, Any]) -> Dict[str, Any]:
    """
    Stitch MCP tools/call 的 result 可能把结构化数据放在 result.structuredContent，
    或放在 result.content[0].text（JSON 字符串）里。
    """
    result = resp.get("result") or {}
    structured = result.get("structuredContent")
    if isinstance(structured, dict) and structured:
        return structured
    content = result.get("content")
    if isinstance(content, list) and content:
        first = content[0]
        if isinstance(first, dict):
            text = first.get("text")
            if isinstance(text, str) and text.strip().startswith("{"):
                try:
                    obj = json.loads(text)
                    if isinstance(obj, dict):
                        return obj
                except Exception:
                    pass
    return {}


def _extract_screens_from_generate_response(resp: Dict[str, Any]) -> list[dict]:
    """
    从 generate_screen_from_text 的返回中提取 screens。
    兼容 structuredContent.outputComponents[*].design.screens 与 content[0].text(JSON) 两种格式。
    """
    out: list[dict] = []
    structured = _stitch_result_structured(resp)
    output_components = structured.get("outputComponents")
    if isinstance(output_components, list):
        for comp in output_components:
            if not isinstance(comp, dict):
                continue
            screens = ((comp.get("design") or {}).get("screens") or [])
            if isinstance(screens, list):
                for s in screens:
                    if isinstance(s, dict):
                        out.append(s)
    return out


def _stitch_cache_dir(workspace: str) -> Path:
    return Path(workspace) / "assets" / "stitch" / ".mcp_screen_cache"


def _save_stitch_screen_cache(*, workspace: str, project_id: str, screens: list[dict]) -> None:
    if not project_id or not isinstance(screens, list) or not screens:
        return
    cache_dir = _stitch_cache_dir(workspace)
    cache_dir.mkdir(parents=True, exist_ok=True)
    cache_file = cache_dir / f"{project_id}.json"
    payload = {
        "project_id": project_id,
        "screens": screens,
        "saved_at": int(time.time()),
    }
    cache_file.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def _load_stitch_screen_cache(*, workspace: str, project_id: str) -> list[dict]:
    if not project_id:
        return []
    cache_file = _stitch_cache_dir(workspace) / f"{project_id}.json"
    if not cache_file.exists():
        return []
    try:
        obj = json.loads(cache_file.read_text(encoding="utf-8"))
    except Exception:
        return []
    screens = obj.get("screens")
    if isinstance(screens, list):
        return [s for s in screens if isinstance(s, dict)]
    return []


def _persist_screens_from_mcp_calls(*, workspace: str, project_id: str, calls: Any) -> int:
    """
    从 mcp calls 中提取 generate_screen_from_text 的 screens 并写入本地缓存。
    返回写入的 screens 数量。
    """
    if not project_id or not isinstance(calls, list):
        return 0
    collected: list[dict] = []
    for c in calls:
        if not (isinstance(c, dict) and c.get("tool") == "generate_screen_from_text"):
            continue
        resp = c.get("response")
        if not isinstance(resp, dict):
            continue
        collected.extend(_extract_screens_from_generate_response(resp))
    if collected:
        _save_stitch_screen_cache(workspace=workspace, project_id=project_id, screens=collected)
    return len(collected)

def _download_to(url: str, out_path: Path) -> bool:
    if not url:
        return False
    with httpx.Client(timeout=httpx.Timeout(connect=20.0, read=60.0, write=30.0, pool=10.0)) as c:
        r = c.get(url)
        if r.status_code != 200:
            return False
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(r.content)
        return True


@app.post("/submit_by_id/{doc_run_id}")
async def submit_by_id(doc_run_id: str, body: SubmitByIdRequest) -> Dict[str, Any]:
    """
    通过 doc_run_id（即 文件名中 __ 后面的 uuid）读取功能文档并提交到 Stitch。
    文件路径约定：assets/function_docs/*__{doc_run_id}.md
    """
    workspace = os.getenv("COZE_WORKSPACE_PATH")
    if not workspace:
        # 兼容未显式注入环境变量的场景：用项目根目录作为 workspace
        workspace = str(Path(__file__).resolve().parents[1])
    pattern = str(Path(workspace) / "assets" / "function_docs" / f"*__{doc_run_id}.md")
    matches = glob.glob(pattern)
    if not matches:
        raise HTTPException(status_code=404, detail=f"doc not found for id={doc_run_id}")

    # 取最新的一个
    matches.sort(key=lambda p: Path(p).stat().st_mtime, reverse=True)
    doc_path = Path(matches[0])
    try:
        product_info = doc_path.read_text(encoding="utf-8")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"failed to read doc: {doc_path}, err={e}")

    # 直接调用节点函数，避免 run_node 的节点 ID 解析问题
    ctx = new_context(method="submit_by_id")

    class _RuntimeShim:
        def __init__(self, context: Context):
            self.context = context

    try:
        node_state = McpStitchInput(
            product_info=product_info,
            api_key=body.api_key,
            stitch_wait_seconds=body.stitch_wait_seconds,
            save_dir=body.save_dir,
        )
        node_result = mcp_stitch_node(
            state=node_state,
            config={},
            runtime=_RuntimeShim(ctx),  # type: ignore[arg-type]
        )
        raw = node_result.model_dump()
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"submit failed: {e}")

    response_data = raw.get("response_data") or {}
    calls = response_data.get("calls") or []
    created_project_id = ""
    created_project_name = ""
    screens_project_id = ""
    screens_project_name = ""
    if isinstance(calls, list):
        # 先从 create_project 解析
        for c in calls:
            if isinstance(c, dict) and c.get("tool") == "create_project":
                resp = c.get("response")
                if isinstance(resp, dict):
                    created_project_id = _extract_project_id_from_create_project_response(resp)
                    try:
                        created_project_name = ((resp.get("result") or {}).get("structuredContent") or {}).get("name") or ""
                    except Exception:
                        created_project_name = ""
                break

        # 如果 list_screens 能提供 screen 的 resource name，则用它校准 project_id
        for c in calls:
            if not (isinstance(c, dict) and c.get("tool") == "list_screens"):
                continue
            resp = c.get("response")
            if not isinstance(resp, dict):
                continue
            structured = _stitch_result_structured(resp)
            screens = structured.get("screens") or []
            if isinstance(screens, list) and screens:
                first = screens[0]
                if isinstance(first, dict):
                    name = first.get("name") or ""
                    if isinstance(name, str) and name.startswith("projects/") and "/screens/" in name:
                        pid = name.split("projects/")[-1].split("/screens/")[0]
                        if pid:
                            screens_project_id = pid
                            screens_project_name = f"projects/{pid}"
                break

    product_id = screens_project_id or created_project_id
    # list_screens 为空时，兜底使用 generate_screen_from_text 返回中的 screens 缓存
    _persist_screens_from_mcp_calls(workspace=workspace, project_id=product_id, calls=calls)
    ok = bool(raw.get("success"))
    auto_fetch_assets: Dict[str, Any] = {"skipped": True}
    # 当 Stitch 提交阶段报错，但项目已创建时，尝试自动拉取/下载资源（所有 screens）
    if (raw.get("success") is False) and product_id:
        auto_fetch_assets = await _auto_fetch_assets_when_failed(
            api_key=body.api_key,
            project_id=product_id,
            save_dir=body.save_dir,
            wait_seconds=body.stitch_wait_seconds,
        )

    base_resp: Dict[str, Any] = {
        "ok": ok,
        "success": raw.get("success"),
        "message": raw.get("message"),
        "product_id": product_id,
        "auto_fetch_assets": auto_fetch_assets,
        "doc_run_id": doc_run_id,
    }

    if not body.verbose:
        return base_resp

    # verbose 模式下返回完整调试信息，便于排查 Stitch MCP 返回结构/下载问题
    base_resp.update(
        {
            "design_url": raw.get("design_url", ""),
            "created_project_id": created_project_id,
            "created_project_name": created_project_name,
            "screens_project_id": screens_project_id,
            "screens_project_name": screens_project_name,
            "mcp_calls": calls,
            "saved_files": raw.get("saved_files") or [],
            "doc_path": str(doc_path),
        }
    )
    return base_resp


async def _auto_fetch_assets_when_failed(*, api_key: str, project_id: str, save_dir: str, wait_seconds: int) -> Dict[str, Any]:
    """
    submit_by_id 的兜底：当 Stitch 提交阶段失败但项目已创建时，自动拉取资源并保存到 assets。
    """
    try:
        req = FetchStitchAssetsRequest(
            api_key=api_key,
            project_id=project_id,
            save_dir=save_dir or "assets/stitch",
            prefer_screen_name="",
            wait_seconds=max(int(wait_seconds or 0), 0),
        )
        result = await fetch_stitch_assets(req)
        result["skipped"] = False
        return result
    except HTTPException as e:
        return {"skipped": False, "ok": False, "error": getattr(e, "detail", str(e))}
    except Exception as e:
        return {"skipped": False, "ok": False, "error": str(e)}


@app.post("/fetch_stitch_assets")
async def fetch_stitch_assets(body: FetchStitchAssetsRequest) -> Dict[str, Any]:
    """
    根据 Stitch 项目信息拉取项目内所有 screens 的 htmlCode/screenshot，并下载保存到 assets 目录。
    """
    api_key = _get_stitch_api_key(body.api_key)
    if not api_key:
        raise HTTPException(status_code=400, detail="GOOGLE_STITCH_API_KEY missing")

    project_id = body.project_id.strip()
    if not project_id:
        raise HTTPException(status_code=400, detail="project_id is required")

    # 有些情况下 screens 需要等待一段时间才会出现，支持按需轮询
    import time

    wait_seconds = max(int(getattr(body, "wait_seconds", 0) or 0), 0)
    poll = max(int(getattr(body, "poll_interval_seconds", 10) or 10), 1)
    # 当调用方未显式等待时，仍做一小段兜底轮询，避免“必须手动刷新项目页后才可见”
    effective_wait_seconds = wait_seconds if wait_seconds > 0 else 12
    effective_poll = poll if wait_seconds > 0 else min(poll, 2)
    deadline = time.time() + effective_wait_seconds
    workspace = os.getenv("COZE_WORKSPACE_PATH")
    if not workspace:
        workspace = str(Path(__file__).resolve().parents[1])

    r: Dict[str, Any] = {}
    structured: Dict[str, Any] = {}
    screens: Any = []
    used_cache = False
    attempt = 0
    while True:
        attempt += 1
        rpc_id = f"fetch:{project_id}:list_screens:{attempt}:{int(time.time() * 1000)}"
        r = _stitch_mcp_tools_call(
            api_key=api_key,
            tool_name="list_screens",
            arguments={"projectId": project_id},
            rpc_id=rpc_id,
        )
        if r.get("_http_status") != 200 or r.get("error"):
            return {"ok": False, "step": "list_screens", "response": r}

        structured = _stitch_result_structured(r)
        screens = structured.get("screens") or []
        if isinstance(screens, list) and screens:
            break
        # 空结果时触发一次项目触达，帮助后端状态更新可见性
        if attempt % 3 == 1:
            try:
                _stitch_mcp_tools_call(
                    api_key=api_key,
                    tool_name="get_project",
                    arguments={"name": f"projects/{project_id}", "projectId": project_id},
                    rpc_id=f"fetch:{project_id}:get_project:{attempt}:{int(time.time() * 1000)}",
                )
            except Exception:
                pass
        if time.time() >= deadline:
            cache_screens = _load_stitch_screen_cache(workspace=workspace, project_id=project_id)
            if cache_screens:
                screens = cache_screens
                used_cache = True
                break
            return {
                "ok": False,
                "step": "list_screens",
                "message": "no screens",
                "response": r,
                "structured": structured,
                "waited_seconds": effective_wait_seconds,
                "attempts": attempt,
            }
        time.sleep(effective_poll)

    # 同一个项目的所有下载统一落在同一目录下：{save_dir}/{project_id}/
    base_dir = Path(workspace) / (body.save_dir or "assets/stitch") / project_id

    saved: list[str] = []
    items: list[dict] = []

    def _screen_id_from_name(name: str) -> str:
        if isinstance(name, str) and "/screens/" in name:
            return name.split("/screens/")[-1]
        return "screen"

    def _safe_dir_name(raw: str) -> str:
        """
        将 screen 标题/文件名转为安全目录名（跨平台、可读）。
        - 只保留中文/英文/数字/下划线/短横线
        - 空白与斜杠等统一转为 "_"
        """
        import re

        if not isinstance(raw, str):
            raw = ""
        s = raw.strip()
        if not s:
            return ""
        s = s.replace("/", "_").replace("\\", "_")
        s = re.sub(r"\s+", "_", s)
        s = re.sub(r"[^\w\u4e00-\u9fff\-]+", "_", s, flags=re.UNICODE)
        s = re.sub(r"_+", "_", s).strip("_")
        return s[:80]

    used_dir_names: set[str] = set()

    def _extract_title_from_html(html_text: str) -> str:
        """
        从 screen.html 中提取 <title>，作为目录名候选。
        """
        import re

        if not isinstance(html_text, str):
            return ""
        m = re.search(r"<title[^>]*>(.*?)</title>", html_text, flags=re.IGNORECASE | re.DOTALL)
        if not m:
            return ""
        t = re.sub(r"\s+", " ", m.group(1)).strip()
        # 有些模板 title 可能是空或占位，做个基本兜底过滤
        if t.lower() in {"", "untitled", "stitch", "document"}:
            return ""
        return t

    for s in screens:
        if not isinstance(s, dict):
            continue
        screen_name = s.get("name", "") or ""
        screen_id = _screen_id_from_name(screen_name)

        # 目录命名：
        # - 优先使用 Stitch 返回的 title（但 list_screens 有时不提供）
        # - 如果 title 为空，则先下载到临时目录（screen_id），再从 screen.html 的 <title> 解析并重命名目录
        title = s.get("title", "") or ""
        if not title:
            # 尝试兼容其他可能字段
            for k in ("displayName", "screenTitle", "nameTitle"):
                v = s.get(k)
                if isinstance(v, str) and v.strip():
                    title = v.strip()
                    break

        temp_dir_name = _safe_dir_name(screen_id) or "screen"
        out_dir = base_dir / temp_dir_name

        screenshot_url = (s.get("screenshot") or {}).get("downloadUrl") or ""
        html_url = (s.get("htmlCode") or {}).get("downloadUrl") or ""

        screenshot_path = out_dir / "screenshot.png"
        html_path = out_dir / "screen.html"

        screenshot_ok = False
        html_ok = False
        if screenshot_url:
            screenshot_ok = _download_to(screenshot_url, screenshot_path)
            if screenshot_ok:
                saved.append(str(screenshot_path))
        if html_url:
            html_ok = _download_to(html_url, html_path)
            if html_ok:
                saved.append(str(html_path))

        # 如果接口没给 title，但 html 下载成功，则从 <title> 里补一个
        if not title and html_ok:
            try:
                html_text = html_path.read_text(encoding="utf-8", errors="ignore")
                title = _extract_title_from_html(html_text) or title
            except Exception:
                pass

        # 最终目录名：优先 title，其次 screen_id；并处理重名
        dir_base = _safe_dir_name(title) or _safe_dir_name(screen_id) or "screen"
        dir_name = dir_base
        if dir_name in used_dir_names:
            dir_name = f"{dir_base}__{screen_id[:8] if isinstance(screen_id, str) else 'dup'}"
        used_dir_names.add(dir_name)

        # 如果临时目录名与最终目录名不同，则重命名目录（移动）
        final_dir = base_dir / dir_name
        if out_dir != final_dir:
            try:
                # 若最终目录已存在（极端情况下），再做一次兜底去重
                if final_dir.exists():
                    final_dir = base_dir / f"{dir_name}__{screen_id[:8] if isinstance(screen_id, str) else 'dup'}"
                out_dir.rename(final_dir)
                out_dir = final_dir
                screenshot_path = out_dir / "screenshot.png"
                html_path = out_dir / "screen.html"
            except Exception:
                # 重命名失败则保留临时目录
                pass

        items.append(
            {
                "screen_name": screen_name,
                "screen_id": screen_id,
                "title": title,
                "dir_name": out_dir.name,
                "screenshot_download_url": screenshot_url,
                "html_download_url": html_url,
                "saved_screenshot": str(screenshot_path) if screenshot_ok else "",
                "saved_html": str(html_path) if html_ok else "",
                "ok": bool(screenshot_ok or html_ok),
            }
        )

    return {
        "ok": True,
        "project_id": project_id,
        "source": "cache" if used_cache else "list_screens",
        "count": len(items),
        "items": items,
        "saved_files": saved,
        "raw_list_screens": r,
    }


@app.get("/get_stitch_project/{project_id}")
async def get_stitch_project(project_id: str, request: Request) -> Dict[str, Any]:
    """
    根据项目 ID 使用 Stitch MCP 获取项目信息。

    - **project_id**: Stitch 项目 ID（不带 projects/ 前缀）
    - **api_key**: 可通过 query param 或 header X-Stitch-Api-Key 传入
    - 自动尝试下载该项目下 screens/html 到 assets/stitch（可通过 query 覆盖）
    """
    # 从 query param 或 header 获取 API key
    api_key = request.query_params.get("api_key", "")
    if not api_key:
        api_key = request.headers.get("X-Stitch-Api-Key", "")
    api_key = _get_stitch_api_key(api_key)

    if not api_key:
        raise HTTPException(status_code=400, detail="GOOGLE_STITCH_API_KEY missing")

    project_id = project_id.strip()
    if not project_id:
        raise HTTPException(status_code=400, detail="project_id is required")

    rpc_id = f"get_project:{project_id}:{int(time.time() * 1000)}"
    r = _stitch_mcp_tools_call(
        api_key=api_key,
        tool_name="get_project",
        arguments={"name": f"projects/{project_id}"},
        rpc_id=rpc_id,
    )

    if r.get("_http_status") != 200 or r.get("error"):
        return {"ok": False, "step": "get_project", "response": r}

    structured = _stitch_result_structured(r)
    # 自动下载资源（默认下载到 assets/stitch）
    save_dir = request.query_params.get("save_dir", "assets/stitch")
    wait_seconds_raw = request.query_params.get("wait_seconds", "12")
    poll_interval_raw = request.query_params.get("poll_interval_seconds", "2")
    try:
        wait_seconds = max(int(wait_seconds_raw), 0)
    except Exception:
        wait_seconds = 12
    try:
        poll_interval_seconds = max(int(poll_interval_raw), 1)
    except Exception:
        poll_interval_seconds = 2

    assets_result = await fetch_stitch_assets(
        FetchStitchAssetsRequest(
            api_key=api_key,
            project_id=project_id,
            save_dir=save_dir,
            wait_seconds=wait_seconds,
            poll_interval_seconds=poll_interval_seconds,
        )
    )

    return {
        "ok": True,
        "project_id": project_id,
        "project": structured,
        "raw_response": r,
        "assets": assets_result,
    }


@app.post("/run")
async def http_run(request: Request) -> Dict[str, Any]:
    """
    自动化全流程接口：
    1. 接收产品名称
    2. 调用 feature_design_node 生成功能设计文档并保存到 assets/function_docs
    3. 调用 MCP Stitch 创建项目并生成 screens
    4. 轮询查询项目信息，下载 screens 到 assets/stitch
    """
    ctx = new_context(method="run", headers=request.headers)
    # 优先使用上游指定的 run_id，保证 cancel 能精确匹配
    upstream_run_id = request.headers.get(HEADER_X_RUN_ID)
    if upstream_run_id:
        ctx.run_id = upstream_run_id
    run_id = ctx.run_id
    request_context.set(ctx)

    try:
        # 解析请求体为 AutoDesignRequest
        body = await request.json()
        req = AutoDesignRequest(**body)

        logger.info(
            f"Starting auto design workflow: "
            f"run_id={run_id}, "
            f"product_name={req.product_name}, "
            f"auto_fetch={req.auto_fetch}"
        )

        result: Dict[str, Any] = {
            "run_id": run_id,
            "product_name": req.product_name,
            "steps": {},
        }

        # Step 1: 调用功能设计节点生成功能设计
        logger.info(f"[Step 1] Generating feature design for: {req.product_name}")
        try:
            design_result = await _call_feature_design(req.product_name, ctx)
            result["steps"]["feature_design"] = {
                "ok": True,
                "product_id": design_result.get("product_id"),
            }
            result["product_id"] = design_result.get("product_id")
            result["product_info"] = design_result.get("product_info")
        except Exception as e:
            logger.error(f"Feature design failed: {e}")
            result["steps"]["feature_design"] = {"ok": False, "error": str(e)}
            result["ok"] = False
            return result

        # Step 2: 保存功能设计文档
        logger.info(f"[Step 2] Saving function document")
        try:
            doc_path = _save_function_doc(
                product_id=design_result["product_id"],
                product_info=design_result["product_info"],
            )
            result["steps"]["save_doc"] = {
                "ok": True,
                "doc_path": str(doc_path),
            }
            result["doc_path"] = str(doc_path)
        except Exception as e:
            logger.error(f"Save document failed: {e}")
            result["steps"]["save_doc"] = {"ok": False, "error": str(e)}
            result["ok"] = False
            return result

        # Step 3: 调用 MCP Stitch 创建项目并生成 screens
        logger.info(f"[Step 3] Creating Stitch project and generating screens")
        try:
            stitch_result = await _call_mcp_stitch(
                product_info=design_result["product_info"],
                api_key=req.api_key,
                stitch_wait_seconds=req.stitch_wait_seconds,
                save_dir=req.save_dir,
                ctx=ctx,
            )
            result["steps"]["mcp_stitch"] = {
                "ok": stitch_result.get("success", False),
                "success": stitch_result.get("success"),
                "message": stitch_result.get("message"),
                "design_url": stitch_result.get("design_url"),
            }
            result["stitch_result"] = stitch_result

            # 提取 project_id
            project_id = ""
            response_data = stitch_result.get("response_data") or {}
            calls = response_data.get("calls") or []
            if isinstance(calls, list):
                for c in calls:
                    if isinstance(c, dict) and c.get("tool") == "create_project":
                        resp = c.get("response")
                        if isinstance(resp, dict):
                            project_id = _extract_project_id_from_create_project_response(resp)
                        break
            result["project_id"] = project_id

            # 缓存 screens
            if project_id:
                cache_workspace = os.getenv("COZE_WORKSPACE_PATH") or str(Path(__file__).resolve().parents[1])
                _persist_screens_from_mcp_calls(
                    workspace=cache_workspace,
                    project_id=project_id,
                    calls=calls,
                )

            if not stitch_result.get("success"):
                # Step 3 失败时：若已创建 project_id，自动查询项目并尝试下载资源
                if project_id:
                    try:
                        project_rpc_id = f"run:{run_id}:get_project:{int(time.time() * 1000)}"
                        project_resp = await asyncio.to_thread(
                            _stitch_mcp_tools_call,
                            api_key=_get_stitch_api_key(req.api_key),
                            tool_name="get_project",
                            arguments={"name": f"projects/{project_id}"},
                            rpc_id=project_rpc_id,
                        )
                        result["steps"]["get_project"] = {
                            "ok": bool(project_resp.get("_http_status") == 200 and not project_resp.get("error")),
                            "response": project_resp,
                        }
                    except Exception as e:
                        result["steps"]["get_project"] = {"ok": False, "error": str(e)}

                    try:
                        auto_fetch_result = await fetch_stitch_assets(
                            FetchStitchAssetsRequest(
                                api_key=req.api_key,
                                project_id=project_id,
                                save_dir=req.save_dir,
                                wait_seconds=req.stitch_wait_seconds,
                                poll_interval_seconds=req.poll_interval,
                            )
                        )
                        result["steps"]["fetch_screens"] = {
                            "ok": auto_fetch_result.get("ok", False),
                            "count": auto_fetch_result.get("count", 0),
                            "saved_files": auto_fetch_result.get("saved_files", []),
                        }
                        result["fetch_result"] = auto_fetch_result
                        # 若兜底下载成功，则整体视为部分成功（已落地资源）
                        if auto_fetch_result.get("ok"):
                            result["ok"] = True
                            result["status"] = "partial_success"
                            return result
                    except Exception as e:
                        result["steps"]["fetch_screens"] = {"ok": False, "error": str(e)}

                result["ok"] = False
                return result
        except Exception as e:
            logger.error(f"MCP Stitch failed: {e}")
            result["steps"]["mcp_stitch"] = {"ok": False, "error": str(e)}
            result["ok"] = False
            return result

        # Step 4: 如果 auto_fetch 为 True，轮询并下载 screens
        if req.auto_fetch and result.get("project_id"):
            logger.info(f"[Step 4] Polling and downloading screens")
            try:
                fetch_result = await _poll_and_download_screens(
                    project_id=result["project_id"],
                    api_key=req.api_key,
                    save_dir=req.save_dir,
                    max_wait_seconds=req.stitch_wait_seconds,
                    poll_interval=req.poll_interval,
                )
                result["steps"]["fetch_screens"] = {
                    "ok": fetch_result.get("ok", False),
                    "count": fetch_result.get("count", 0),
                    "saved_files": fetch_result.get("saved_files", []),
                }
                result["fetch_result"] = fetch_result
                if not fetch_result.get("ok"):
                    result["ok"] = False
                    return result
            except Exception as e:
                logger.error(f"Fetch screens failed: {e}")
                result["steps"]["fetch_screens"] = {"ok": False, "error": str(e)}
                result["ok"] = False
                return result
        else:
            result["steps"]["fetch_screens"] = {"ok": True, "skipped": True}

        result["ok"] = True
        return result

    except json.JSONDecodeError as e:
        logger.error(f"JSON decode error in http_run: {e}, traceback: {traceback.format_exc()}")
        raise HTTPException(status_code=400, detail=f"Invalid JSON format, {extract_core_stack()}")

    except asyncio.CancelledError:
        logger.info(f"Request cancelled for run_id: {run_id}")
        result = {"status": "cancelled", "run_id": run_id, "message": "Execution was cancelled"}
        return result

    except Exception as e:
        # 使用错误分类器获取错误信息
        error_response = service.error_classifier.get_error_response(e, {"node_name": "http_run", "run_id": run_id})
        logger.error(
            f"Unexpected error in http_run: [{error_response['error_code']}] {error_response['error_message']}, "
            f"traceback: {traceback.format_exc()}", exc_info=True
        )
        raise HTTPException(
            status_code=500,
            detail={
                "error_code": error_response["error_code"],
                "error_message": error_response["error_message"],
                "stack_trace": extract_core_stack(),
            }
        )
    finally:
        cozeloop.flush()



HEADER_X_WORKFLOW_STREAM_MODE = "x-workflow-stream-mode"


class AutoDesignRequest(BaseModel):
    """自动化产品设计请求"""
    product_name: str = Field(..., description="产品名称（必填）")
    api_key: str = Field(default="", description="Google Stitch API Key（可选，默认从环境变量读取）")
    stitch_wait_seconds: int = Field(default=300, description="提交后等待多少秒再拉取资源（默认 300 秒）")
    save_dir: str = Field(default="assets/stitch", description="保存生成资源的本地目录（相对工作区）")
    auto_fetch: bool = Field(default=True, description="是否自动轮询获取 screens 并下载（默认 true）")
    poll_interval: int = Field(default=10, description="轮询间隔秒数（默认 10）")


async def _call_feature_design(product_name: str, ctx: Context) -> Dict[str, Any]:
    """调用功能设计节点生成设计文档"""
    from graphs.nodes.feature_design_node import feature_design_node
    from graphs.state import FeatureDesignInput

    class _RuntimeShim:
        def __init__(self, context: Context):
            self.context = context

    node_state = FeatureDesignInput(product_name=product_name)
    node_result = feature_design_node(
        state=node_state,
        config={"metadata": {"llm_cfg": "config/feature_design_llm_cfg.json"}},
        runtime=_RuntimeShim(ctx),
    )
    return {
        "product_id": node_result.product_id,
        "product_info": node_result.product_info,
    }


def _save_function_doc(product_id: str, product_info: str) -> Path:
    """保存功能设计文档到 assets/function_docs"""
    workspace = os.getenv("COZE_WORKSPACE_PATH") or str(Path(__file__).resolve().parents[1])
    docs_dir = Path(workspace) / "assets" / "function_docs"
    docs_dir.mkdir(parents=True, exist_ok=True)

    # 从 product_id 提取 run_id（格式: 产品名__run_id）
    run_id = product_id.split("__")[-1] if "__" in product_id else product_id
    safe_name = product_id.split("__")[0] if "__" in product_id else "product"

    # 文件名: {safe_name}__{run_id}.md
    file_path = docs_dir / f"{safe_name}__{run_id}.md"
    file_path.write_text(product_info, encoding="utf-8")
    return file_path


async def _call_mcp_stitch(
    product_info: str,
    api_key: str,
    stitch_wait_seconds: int,
    save_dir: str,
    ctx: Context,
) -> Dict[str, Any]:
    """调用 MCP Stitch 节点创建项目并生成 screens"""
    from graphs.nodes.mcp_stitch_node import mcp_stitch_node
    from graphs.state import McpStitchInput

    class _RuntimeShim:
        def __init__(self, context: Context):
            self.context = context

    node_state = McpStitchInput(
        product_info=product_info,
        api_key=api_key,
        stitch_wait_seconds=stitch_wait_seconds,
        save_dir=save_dir,
    )
    node_result = mcp_stitch_node(
        state=node_state,
        config={},
        runtime=_RuntimeShim(ctx),
    )
    return node_result.model_dump()


async def _poll_and_download_screens(
    project_id: str,
    api_key: str,
    save_dir: str,
    max_wait_seconds: int,
    poll_interval: int,
) -> Dict[str, Any]:
    """轮询查询项目 screens 并下载资源"""
    api_key = _get_stitch_api_key(api_key)
    if not api_key:
        return {"ok": False, "error": "API key missing"}

    workspace = os.getenv("COZE_WORKSPACE_PATH") or str(Path(__file__).resolve().parents[1])
    base_dir = Path(workspace) / save_dir / project_id

    deadline = time.time() + max_wait_seconds
    attempt = 0

    while True:
        attempt += 1
        # 1. 查询项目信息
        rpc_id_project = f"auto_poll:{project_id}:get_project:{attempt}"
        r_project = await asyncio.to_thread(
            _stitch_mcp_tools_call,
            api_key=api_key,
            tool_name="get_project",
            arguments={"name": f"projects/{project_id}"},
            rpc_id=rpc_id_project,
        )

        # 2. 查询 screens 列表
        rpc_id_screens = f"auto_poll:{project_id}:list_screens:{attempt}"
        r_screens = await asyncio.to_thread(
            _stitch_mcp_tools_call,
            api_key=api_key,
            tool_name="list_screens",
            arguments={"projectId": project_id},
            rpc_id=rpc_id_screens,
        )

        if r_screens.get("_http_status") == 200 and not r_screens.get("error"):
            structured = _stitch_result_structured(r_screens)
            screens = structured.get("screens") or []

            if screens:
                # 检查是否有可下载的资源
                has_assets = False
                for s in screens:
                    if isinstance(s, dict):
                        sc_url = (s.get("screenshot") or {}).get("downloadUrl") or ""
                        hc_url = (s.get("htmlCode") or {}).get("downloadUrl") or ""
                        if sc_url or hc_url:
                            has_assets = True
                            break

                if has_assets or time.time() >= deadline:
                    # 下载所有 screens
                    return await _download_all_screens(
                        project_id=project_id,
                        screens=screens,
                        api_key=api_key,
                        base_dir=base_dir,
                        r_project=r_project,
                        r_screens=r_screens,
                    )

        if time.time() >= deadline:
            return {
                "ok": False,
                "error": "Timeout waiting for screens",
                "project_id": project_id,
                "attempts": attempt,
                "project_response": r_project,
                "screens_response": r_screens,
            }

        await asyncio.sleep(poll_interval)


async def _download_all_screens(
    project_id: str,
    screens: list,
    api_key: str,
    base_dir: Path,
    r_project: Dict[str, Any],
    r_screens: Dict[str, Any],
) -> Dict[str, Any]:
    """下载所有 screens 的资源"""
    saved: list[str] = []
    items: list[dict] = []
    used_dir_names: set[str] = set()

    def _screen_id_from_name(name: str) -> str:
        if isinstance(name, str) and "/screens/" in name:
            return name.split("/screens/")[-1]
        return "screen"

    def _safe_dir_name(raw: str) -> str:
        import re
        if not isinstance(raw, str):
            raw = ""
        s = raw.strip()
        if not s:
            return ""
        s = s.replace("/", "_").replace("\\", "_")
        s = re.sub(r"\s+", "_", s)
        s = re.sub(r"[^\w\u4e00-\u9fff\-]+", "_", s, flags=re.UNICODE)
        s = re.sub(r"_+", "_").strip("_")
        return s[:80]

    for s in screens:
        if not isinstance(s, dict):
            continue

        screen_name = s.get("name", "") or ""
        screen_id = _screen_id_from_name(screen_name)

        # 获取 title
        title = s.get("title", "") or ""
        if not title:
            for k in ("displayName", "screenTitle", "nameTitle"):
                v = s.get(k)
                if isinstance(v, str) and v.strip():
                    title = v.strip()
                    break

        # 目录命名
        dir_base = _safe_dir_name(title) or _safe_dir_name(screen_id) or "screen"
        dir_name = dir_base
        if dir_name in used_dir_names:
            dir_name = f"{dir_base}__{screen_id[:8] if isinstance(screen_id, str) else 'dup'}"
        used_dir_names.add(dir_name)

        out_dir = base_dir / dir_name
        out_dir.mkdir(parents=True, exist_ok=True)

        screenshot_url = (s.get("screenshot") or {}).get("downloadUrl") or ""
        html_url = (s.get("htmlCode") or {}).get("downloadUrl") or ""

        screenshot_path = out_dir / "screenshot.png"
        html_path = out_dir / "screen.html"

        screenshot_ok = False
        html_ok = False

        if screenshot_url:
            screenshot_ok = await asyncio.to_thread(_download_to, screenshot_url, screenshot_path)
            if screenshot_ok:
                saved.append(str(screenshot_path))

        if html_url:
            html_ok = await asyncio.to_thread(_download_to, html_url, html_path)
            if html_ok:
                saved.append(str(html_path))

        items.append({
            "screen_name": screen_name,
            "screen_id": screen_id,
            "title": title,
            "dir_name": dir_name,
            "saved_screenshot": str(screenshot_path) if screenshot_ok else "",
            "saved_html": str(html_path) if html_ok else "",
            "ok": bool(screenshot_ok or html_ok),
        })

    return {
        "ok": True,
        "project_id": project_id,
        "count": len(items),
        "items": items,
        "saved_files": saved,
        "project_info": _stitch_result_structured(r_project),
        "raw_project_response": r_project,
        "raw_screens_response": r_screens,
    }


def _register_task(run_id: str, task: asyncio.Task):
    service.running_tasks[run_id] = task


@app.post("/stream_run")
async def http_stream_run(request: Request):
    ctx = new_context(method="stream_run", headers=request.headers)
    # 优先使用上游指定的 run_id，保证 cancel 能精确匹配
    upstream_run_id = request.headers.get(HEADER_X_RUN_ID)
    if upstream_run_id:
        ctx.run_id = upstream_run_id
    workflow_stream_mode = request.headers.get(HEADER_X_WORKFLOW_STREAM_MODE, "").lower()
    workflow_debug = workflow_stream_mode == "debug"
    request_context.set(ctx)
    raw_body = await request.body()
    try:
        body_text = raw_body.decode("utf-8")
    except Exception as e:
        body_text = str(raw_body)
        raise HTTPException(status_code=400,
                            detail=f"Invalid JSON format: {body_text}, traceback: {extract_core_stack()}, error: {e}")
    run_id = ctx.run_id
    is_agent = graph_helper.is_agent_proj()
    logger.info(
        f"Received request for /stream_run: "
        f"run_id={run_id}, "
        f"is_agent_project={is_agent}, "
        f"query={dict(request.query_params)}, "
        f"body={body_text}"
    )
    try:
        payload = await request.json()
    except json.JSONDecodeError as e:
        logger.error(f"JSON decode error in http_stream_run: {e}, traceback: {traceback.format_exc()}")
        raise HTTPException(status_code=400, detail=f"Invalid JSON format:{extract_core_stack()}")

    if is_agent:
        stream_generator = agent_stream_handler(
            payload=payload,
            ctx=ctx,
            run_id=run_id,
            stream_sse_func=service.stream_sse,
            sse_event_func=service._sse_event,
            error_classifier=service.error_classifier,
            register_task_func=_register_task,
        )
    else:
        stream_generator = workflow_stream_handler(
            payload=payload,
            ctx=ctx,
            run_id=run_id,
            stream_sse_func=service.stream_sse,
            sse_event_func=service._sse_event,
            error_classifier=service.error_classifier,
            register_task_func=_register_task,
            run_opt=RunOpt(workflow_debug=workflow_debug),
        )

    response = StreamingResponse(stream_generator, media_type="text/event-stream")
    return response

@app.post("/cancel/{run_id}")
async def http_cancel(run_id: str, request: Request):
    """
    取消指定run_id的执行

    使用asyncio.Task.cancel()实现取消,这是Python标准的异步任务取消机制。
    LangGraph会在节点之间的await点检查CancelledError,实现优雅取消。
    """
    ctx = new_context(method="cancel", headers=request.headers)
    request_context.set(ctx)
    logger.info(f"Received cancel request for run_id: {run_id}")
    result = service.cancel_run(run_id, ctx)
    return result


@app.post(path="/node_run/{node_id}")
async def http_node_run(node_id: str, request: Request):
    raw_body = await request.body()
    try:
        body_text = raw_body.decode("utf-8")
    except UnicodeDecodeError:
        body_text = str(raw_body)
        raise HTTPException(status_code=400, detail=f"Invalid JSON format: {body_text}")
    ctx = new_context(method="node_run", headers=request.headers)
    request_context.set(ctx)
    logger.info(
        f"Received request for /node_run/{node_id}: "
        f"query={dict(request.query_params)}, "
        f"body={body_text}",
    )

    try:
        payload = await request.json()
    except json.JSONDecodeError as e:
        logger.error(f"JSON decode error in http_node_run: {e}, traceback: {traceback.format_exc()}")
        raise HTTPException(status_code=400, detail=f"Invalid JSON format:{extract_core_stack()}")
    try:
        return await service.run_node(node_id, payload, ctx)
    except KeyError:
        raise HTTPException(status_code=404,
                            detail=f"node_id '{node_id}' not found or input miss required fields, traceback: {extract_core_stack()}")
    except Exception as e:
        # 使用错误分类器获取错误信息
        error_response = service.error_classifier.get_error_response(e, {"node_name": node_id})
        logger.error(
            f"Unexpected error in http_node_run: [{error_response['error_code']}] {error_response['error_message']}, "
            f"traceback: {traceback.format_exc()}", exc_info=True
        )
        raise HTTPException(
            status_code=500,
            detail={
                "error_code": error_response["error_code"],
                "error_message": error_response["error_message"],
                "stack_trace": extract_core_stack(),
            }
        )
    finally:
        cozeloop.flush()


@app.post("/v1/chat/completions")
async def openai_chat_completions(request: Request):
    """OpenAI Chat Completions API 兼容接口"""
    ctx = new_context(method="openai_chat", headers=request.headers)
    request_context.set(ctx)

    logger.info(f"Received request for /v1/chat/completions: run_id={ctx.run_id}")

    try:
        payload = await request.json()
        return await openai_handler.handle(payload, ctx)
    except json.JSONDecodeError as e:
        logger.error(f"JSON decode error in openai_chat_completions: {e}")
        raise HTTPException(status_code=400, detail="Invalid JSON format")
    finally:
        cozeloop.flush()


@app.get("/health")
async def health_check():
    try:
        # 这里可以添加更多的健康检查逻辑
        return {
            "status": "ok",
            "message": "Service is running",
        }
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


@app.get(path="/graph_parameter")
async def http_graph_inout_parameter(request: Request):
    return service.graph_inout_schema()

def parse_args():
    parser = argparse.ArgumentParser(description="Start FastAPI server")
    parser.add_argument("-m", type=str, default="http", help="Run mode, support http,flow,node")
    parser.add_argument("-n", type=str, default="", help="Node ID for single node run")
    parser.add_argument("-p", type=int, default=5000, help="HTTP server port")
    parser.add_argument("-i", type=str, default="", help="Input JSON string for flow/node mode")
    return parser.parse_args()


def parse_input(input_str: str) -> Dict[str, Any]:
    """Parse input string, support both JSON string and plain text"""
    if not input_str:
        return {"text": "你好"}

    # Try to parse as JSON first
    try:
        return json.loads(input_str)
    except json.JSONDecodeError:
        # If not valid JSON, treat as plain text
        return {"text": input_str}

def start_http_server(port):
    workers = 1
    reload = False
    if graph_helper.is_dev_env():
        reload = True

    logger.info(f"Start HTTP Server, Port: {port}, Workers: {workers}")
    uvicorn.run("main:app", host="0.0.0.0", port=port, reload=reload, workers=workers)

if __name__ == "__main__":
    args = parse_args()
    if args.m == "http":
        start_http_server(args.p)
    elif args.m == "flow":
        payload = parse_input(args.i)
        result = asyncio.run(service.run(payload))
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif args.m == "node" and args.n:
        payload = parse_input(args.i)
        result = asyncio.run(service.run_node(args.n, payload))
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif args.m == "agent":
        agent_ctx = new_context(method="agent")
        for chunk in service.stream(
                {
                    "type": "query",
                    "session_id": "1",
                    "message": "你好",
                    "content": {
                        "query": {
                            "prompt": [
                                {
                                    "type": "text",
                                    "content": {"text": "现在几点了？请调用工具获取当前时间"},
                                }
                            ]
                        }
                    },
                },
                run_config={"configurable": {"session_id": "1"}},
                ctx=agent_ctx,
        ):
            print(chunk)
