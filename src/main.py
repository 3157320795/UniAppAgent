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

class FetchStitchAssetsRequest(BaseModel):
    api_key: str = Field(default="", description="Google Stitch API Key（可选）")
    project_id: str = Field(..., description="Stitch 项目 ID（不带 projects/ 前缀）")
    save_dir: str = Field(default="assets/stitch", description="保存生成资源的本地目录（相对工作区）")
    prefer_screen_name: str = Field(default="", description="优先匹配的 screen resource name，如 projects/{p}/screens/{s}")

def _get_stitch_api_key(explicit: str) -> str:
    if explicit and explicit != "YOUR-API-KEY":
        return explicit
    return os.getenv("GOOGLE_STITCH_API_KEY", "")

def _stitch_mcp_tools_call(*, api_key: str, tool_name: str, arguments: Dict[str, Any], rpc_id: str) -> Dict[str, Any]:
    url = "https://stitch.googleapis.com/mcp"
    headers = {"X-Goog-Api-Key": api_key, "Content-Type": "application/json"}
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

    return {
        "ok": bool(raw.get("success")),
        "success": raw.get("success"),
        "message": raw.get("message"),
        "design_url": raw.get("design_url", ""),
        "created_project_id": created_project_id,
        "created_project_name": created_project_name,
        "screens_project_id": screens_project_id,
        "screens_project_name": screens_project_name,
        "mcp_calls": calls,
        "saved_files": raw.get("saved_files") or [],
        "doc_path": str(doc_path),
        "doc_run_id": doc_run_id,
    }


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

    r = _stitch_mcp_tools_call(
        api_key=api_key,
        tool_name="list_screens",
        arguments={"projectId": project_id},
        rpc_id=f"fetch:{project_id}:list_screens",
    )
    if r.get("_http_status") != 200 or r.get("error"):
        return {"ok": False, "step": "list_screens", "response": r}

    structured = _stitch_result_structured(r)
    screens = structured.get("screens") or []
    if not isinstance(screens, list) or not screens:
        return {"ok": False, "step": "list_screens", "message": "no screens", "response": r, "structured": structured}

    workspace = os.getenv("COZE_WORKSPACE_PATH")
    if not workspace:
        workspace = str(Path(__file__).resolve().parents[1])
    base_dir = Path(workspace) / (body.save_dir or "assets/stitch") / project_id

    saved: list[str] = []
    items: list[dict] = []

    def _screen_id_from_name(name: str) -> str:
        if isinstance(name, str) and "/screens/" in name:
            return name.split("/screens/")[-1]
        return "screen"

    for s in screens:
        if not isinstance(s, dict):
            continue
        screen_name = s.get("name", "") or ""
        screen_id = _screen_id_from_name(screen_name)
        out_dir = base_dir / screen_id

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

        items.append(
            {
                "screen_name": screen_name,
                "screen_id": screen_id,
                "title": s.get("title", ""),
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
        "count": len(items),
        "items": items,
        "saved_files": saved,
        "raw_list_screens": r,
    }
@app.post("/run")
async def http_run(request: Request) -> Dict[str, Any]:
    global result
    raw_body = await request.body()
    try:
        body_text = raw_body.decode("utf-8")
    except Exception as e:
        body_text = str(raw_body)
        raise HTTPException(status_code=400,
                            detail=f"Invalid JSON format: {body_text}, traceback: {traceback.format_exc()}, error: {e}")

    ctx = new_context(method="run", headers=request.headers)
    # 优先使用上游指定的 run_id，保证 cancel 能精确匹配
    upstream_run_id = request.headers.get(HEADER_X_RUN_ID)
    if upstream_run_id:
        ctx.run_id = upstream_run_id
    run_id = ctx.run_id
    request_context.set(ctx)

    logger.info(
        f"Received request for /run: "
        f"run_id={run_id}, "
        f"query={dict(request.query_params)}, "
        f"body={body_text}"
    )

    try:
        payload = await request.json()

        # 创建任务并记录 - 这是关键，让我们可以通过run_id取消任务
        task = asyncio.create_task(service.run(payload, ctx))
        service.running_tasks[run_id] = task

        try:
            result = await asyncio.wait_for(task, timeout=float(TIMEOUT_SECONDS))
        except asyncio.TimeoutError:
            logger.error(f"Run execution timeout after {TIMEOUT_SECONDS}s for run_id: {run_id}")
            task.cancel()
            try:
                result = await task
            except asyncio.CancelledError:
                return {
                    "status": "timeout",
                    "run_id": run_id,
                    "message": f"Execution timeout: exceeded {TIMEOUT_SECONDS} seconds"
                }

        if not result:
            result = {}
        if isinstance(result, dict):
            result["run_id"] = run_id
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
