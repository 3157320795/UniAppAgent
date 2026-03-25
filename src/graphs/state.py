"""
工作流状态定义
"""
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field


class GlobalState(BaseModel):
    """全局状态定义"""
    product_name: str = Field(default="", description="用户输入的产品名称")
    product_id: str = Field(default="", description="产品ID（默认 {产品名}__{run_id}）")
    api_key: str = Field(default="", description="Google Stitch API Key（可选）")
    confirmed: bool = Field(default=False, description="是否已确认提交到 Stitch")
    stitch_wait_seconds: int = Field(default=300, description="提交后等待多少秒再拉取资源（默认 300 秒）")
    save_dir: str = Field(default="assets/stitch", description="保存生成资源的本地目录（相对工作区）")
    product_info: str = Field(default="", description="产品信息及功能描述")
    success: bool = Field(default=False, description="MCP 调用是否成功")
    message: str = Field(default="", description="操作结果消息")
    design_url: str = Field(default="", description="设计链接")
    response_data: Optional[Dict[str, Any]] = Field(default=None, description="MCP 响应数据（调试用）")
    saved_files: List[str] = Field(default_factory=list, description="已保存到本地的文件路径列表")


class GraphInput(BaseModel):
    """工作流输入"""
    product_name: str = Field(..., description="移动应用产品名称")
    api_key: str = Field(default="", description="Google Stitch API Key（可选，如不提供则使用环境变量 GOOGLE_STITCH_API_KEY）")
    confirmed: bool = Field(default=False, description="是否确认将设计提交到 Stitch")
    stitch_wait_seconds: int = Field(default=300, description="提交后等待多少秒再拉取资源（默认 300 秒）")
    save_dir: str = Field(default="assets/stitch", description="保存生成资源的本地目录（相对工作区）")


class GraphOutput(BaseModel):
    """工作流输出"""
    product_id: str = Field(default="", description="产品ID（默认 {产品名}__{run_id}）")
    product_info: str = Field(..., description="产品信息及功能描述")
    success: bool = Field(..., description="MCP 调用是否成功")
    message: str = Field(..., description="操作结果消息")
    design_url: str = Field(default="", description="设计链接")
    response_data: Optional[Dict[str, Any]] = Field(default=None, description="MCP 响应数据（调试用）")
    saved_files: List[str] = Field(default_factory=list, description="已保存到本地的文件路径列表")


class FeatureDesignInput(BaseModel):
    """产品功能设计节点输入"""
    product_name: str = Field(..., description="移动应用产品名称")


class FeatureDesignOutput(BaseModel):
    """产品功能设计节点输出"""
    product_id: str = Field(default="", description="产品ID（默认 {产品名}__{run_id}）")
    product_info: str = Field(..., description="产品信息及功能描述")


class McpStitchInput(BaseModel):
    """MCP Stitch 节点输入"""
    product_info: str = Field(..., description="产品信息及功能描述")
    api_key: str = Field(default="", description="Google Stitch API Key（可选）")
    stitch_wait_seconds: int = Field(default=300, description="提交后等待多少秒再拉取资源（默认 300 秒）")
    save_dir: str = Field(default="assets/stitch", description="保存生成资源的本地目录（相对工作区）")


class McpStitchOutput(BaseModel):
    """MCP Stitch 节点输出"""
    success: bool = Field(..., description="操作是否成功")
    message: str = Field(..., description="操作结果消息")
    design_url: str = Field(default="", description="设计链接")
    response_data: Optional[Dict[str, Any]] = Field(default=None, description="响应数据")
    saved_files: List[str] = Field(default_factory=list, description="已保存到本地的文件路径列表")
