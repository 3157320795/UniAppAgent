# 移动应用产品功能设计与自动化工作流

## 项目概述
- **名称**: 移动应用产品功能设计与自动化
- **功能**: 根据用户输入的产品名称，使用 app-function-designer 技能设计完整的产品功能方案，并通过 MCP 工具提交到 Google Stitch

## 工作流程
```
用户输入产品名称 
  → LLM 按技能框架设计功能（应用类型判断、功能模块、页面设计、数据表、交互流程）
  → MCP Stitch 节点调用 Google Stitch API 提交设计
```

## 节点清单

| 节点名 | 文件位置 | 类型 | 功能描述 | 分支逻辑 | 配置文件 |
|-------|---------|------|---------|---------|---------|
| feature_design | `nodes/feature_design_node.py` | agent | 使用 LLM 按 app-function-designer 技能设计产品功能 | - | `config/feature_design_llm_cfg.json` |
| mcp_stitch | `nodes/mcp_stitch_node.py` | task | 使用 MCP 协议调用 Google Stitch API 提交产品设计 | - | - |

**类型说明**: task(任务节点) / agent(大模型节点) / condition(条件分支) / looparray(列表循环) / loopcond(条件循环)

## 子图清单
本项目无子图

## 技能使用

### app-function-designer 技能
- **节点**: `feature_design_node`
- **用途**: 根据移动应用产品名称设计单机工具类应用的完整功能方案
- **输出内容**:
  1. **产品概述**: 应用类型判断（实体管理类/普通工具类）、产品定位
  2. **功能模块设计**: 
     - 实体管理类应用：6-8个功能模块
     - 普通工具类应用：6-8个功能点
  3. **应用页面设计**: 3-5个一级主页面详细布局
  4. **数据表设计**: 本地数据库表结构
  5. **交互流程设计**: 核心操作流程和自动化功能
  6. **合规性检查**: 约束条件检查

### MCP 工具调用
- **节点**: `mcp_stitch_node`
- **协议**: Model Context Protocol (MCP)
- **API**: `https://stitch.googleapis.com/mcp`
- **功能**: 使用 MCP 协议调用 Google Stitch API 提交产品功能设计

### 大语言模型 (LLM)
- **节点**: `feature_design_node`
- **模型**: doubao-seed-1-8-251228
- **技能文档**: `/skills/public/prod/llm`

## 输入输出

### 输入 (GraphInput)
- `product_name`: 移动应用产品名称（字符串）
- `api_key`: Google Stitch API Key（可选，不提供则使用环境变量）

### 输出 (GraphOutput)
- `product_info`: 完整的产品功能设计文档（Markdown格式字符串）
- `success`: MCP 调用是否成功（布尔值）
- `message`: 操作结果消息（字符串）
- `design_url`: 设计链接（字符串，可选）

## 使用方法

### 方式1：使用环境变量配置 API Key

```bash
# 设置环境变量
export GOOGLE_STITCH_API_KEY="your-api-key-here"
```

```python
from graphs.graph import main_graph

# 运行工作流
result = main_graph.invoke({
    "product_name": "智能记账本"
})

print(result["product_info"])
print(result["success"])
print(result["message"])
if result.get("design_url"):
    print(f"设计链接: {result['design_url']}")
```

### 方式2：运行时传入 API Key

```python
from graphs.graph import main_graph

result = main_graph.invoke({
    "product_name": "智能记账本",
    "api_key": "your-api-key-here"
})
```

### 方式3：不使用 API（仅生成文档）

```python
from graphs.graph import main_graph

# 不提供 API Key，仅生成产品功能设计文档
result = main_graph.invoke({
    "product_name": "智能记账本"
})

# 如果未配置 API Key，会生成文档但提示需要配置
print(result["product_info"])
```

## 获取 Google Stitch API Key

### 步骤1：创建 Google Cloud 项目
1. 访问 [Google Cloud Console](https://console.cloud.google.com/)
2. 创建新项目或选择现有项目

### 步骤2：启用 Stitch API
1. 在项目中启用 Stitch API
2. 配置 API 访问权限

### 步骤3：创建 API 凭据
1. 进入 "API 和服务" > "凭据"
2. 创建 API Key
3. 限制 API Key 的使用范围（可选但推荐）

### 步骤4：配置工作流
```bash
# 方式1：环境变量
export GOOGLE_STITCH_API_KEY="AIza..."

# 方式2：运行时传参
main_graph.invoke({
    "product_name": "你的产品名",
    "api_key": "AIza..."
})
```

## MCP 配置说明

### MCP 服务器配置
```json
{
  "mcpServers": {
    "stitch": {
      "url": "https://stitch.googleapis.com/mcp",
      "headers": {
        "X-Goog-Api-Key": "YOUR-API-KEY"
      }
    }
  }
}
```

### MCP 请求格式
```json
{
  "method": "tools/call",
  "params": {
    "name": "create_design",
    "arguments": {
      "content": "产品功能设计文档...",
      "format": "markdown"
    }
  }
}
```

## 输出示例（智能记账本）

### 产品概述
- **应用类型**: 普通工具类应用（无实体关键词）
- **目标用户**: 个人日常消费记录者、家庭收支管理者
- **核心价值**: 快速记录日常收支，自动分类统计，生成可视化报表

### 功能模块（共8个功能点）
1. **快速记账模块**（3个功能点）
   - 快捷收支录入
   - 收支模板保存
   - 账单拍照存档

2. **分类管理模块**（2个功能点）
   - 自定义收支分类
   - 分类智能匹配

3. **统计分析模块**（3个功能点）
   - 时间维度统计
   - 分类维度统计
   - 收支对比分析

### 应用页面设计（4个一级主页面）
1. **首页（快速记账页）**: 收支总览、快速记账、最近记录
2. **分类页面**: 收支分类管理、统计展示
3. **统计分析页**: 数据图表、详细数据列表
4. **我的页面**: 用户设置、数据备份、系统设置

### 数据表设计（4个表）
- bills（账单记录表）
- categories（分类表）
- templates（记账模板表）
- backups（数据备份表）

## 常见问题

### Q: 提示"未配置 Google Stitch API Key"？
A: 请通过以下方式之一提供 API Key：
1. 设置环境变量：`export GOOGLE_STITCH_API_KEY="your-key"`
2. 运行时传参：`main_graph.invoke({"product_name": "xxx", "api_key": "your-key"})`

### Q: API Key 无效或过期？
A: 请检查：
1. API Key 是否正确复制
2. API Key 是否已启用 Stitch API
3. API Key 是否有足够的配额

### Q: 连接超时或网络错误？
A: 可能原因：
1. 网络连接问题
2. MCP 服务器不可用
3. 需要配置代理

### Q: 如何在本地环境运行？
A: 
1. 安装依赖：`pip install -r requirements.txt`
2. 配置环境变量
3. 运行工作流

## 代理配置

### 配置文件
- **位置**: `assets/proxy_config.yaml`
- **协议**: VLESS + WebSocket + TLS
- **端口**: 7890 (HTTP/SOCKS5 混合端口)

### 启动代理

**方式1：使用启动脚本**
```bash
source scripts/start_proxy.sh
```

**方式2：手动启动 Clash/Mihomo**
```bash
# 安装 mihomo (推荐)
# macOS: brew install mihomo
# Linux: 从 https://github.com/MetaCubeX/mihomo/releases 下载

# 启动代理
mihomo -f assets/proxy_config.yaml -d /tmp/mihomo
```

**方式3：设置环境变量**
```bash
# 如果已有代理运行在 7890 端口
export HTTP_PROXY=http://127.0.0.1:7890
export HTTPS_PROXY=http://127.0.0.1:7890
export NO_PROXY=localhost,127.0.0.1,::1
```

### 验证代理
```bash
# 测试代理连接
curl -x http://127.0.0.1:7890 https://www.google.com

# 查看当前代理节点
curl http://127.0.0.1:9090/proxies
```

### 代理节点信息
```yaml
name: 🇺🇸_US_美国
type: vless
server: vip1.kaixincloud.top
port: 443
uuid: 9e4f36da-8f61-44f8-a9a7-0fd3a8d81234
network: ws
tls: true
```

## 设计框架约束
本工作流严格遵循 app-function-designer 技能的设计框架：

### 必须遵守
- ✅ 单机工具类应用（无联机功能）
- ✅ 数据仅本地存储
- ✅ 功能与产品名称高度相关
- ✅ 实体管理类应用：功能模块6-8个
- ✅ 普通工具类应用：功能点总数6-8个
- ✅ 一级主页面数量：3-5个

### 严禁内容
- ❌ 所有联网功能（扫码、社区、评论、分享、同步、在线查询等）
- ❌ 金融理财内容（股票、基金、投资等）
- ❌ 单一资讯类应用（纯新闻、百科、科普阅读）
- ❌ 游戏属性（玩法、道具、关卡、排名）
- ❌ 过多物品盘点功能（不超过1个模块）

## 技能文档参考
- 设计框架: `/skills/user/app-function-designer/references/design-framework.md`
- 输出模板: `/skills/user/app-function-designer/assets/function-design-template.md`
- 案例参考: `/skills/user/app-function-designer/references/examples.md`
