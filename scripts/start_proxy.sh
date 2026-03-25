#!/bin/bash
# 代理启动脚本
# 使用方法: source scripts/start_proxy.sh

# 代理配置文件路径
PROXY_CONFIG="${PROXY_CONFIG:-assets/proxy_config.yaml}"
PROXY_PORT="${PROXY_PORT:-7890}"

# 颜色输出
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}  代理配置启动脚本${NC}"
echo -e "${GREEN}========================================${NC}"

# 检查配置文件是否存在
if [ ! -f "$PROXY_CONFIG" ]; then
    echo -e "${RED}错误: 代理配置文件不存在: $PROXY_CONFIG${NC}"
    exit 1
fi

echo -e "${GREEN}配置文件: $PROXY_CONFIG${NC}"
echo -e "${GREEN}代理端口: $PROXY_PORT${NC}"

# 设置环境变量
export HTTP_PROXY="http://127.0.0.1:${PROXY_PORT}"
export HTTPS_PROXY="http://127.0.0.1:${PROXY_PORT}"
export NO_PROXY="localhost,127.0.0.1,::1"

echo -e "\n${GREEN}环境变量已设置:${NC}"
echo -e "  HTTP_PROXY=$HTTP_PROXY"
echo -e "  HTTPS_PROXY=$HTTPS_PROXY"
echo -e "  NO_PROXY=$NO_PROXY"

# 检查是否已安装 clash/mihomo
if command -v mihomo &> /dev/null; then
    echo -e "\n${GREEN}检测到 mihomo，正在启动...${NC}"
    mihomo -f "$PROXY_CONFIG" -d /tmp/mihomo
elif command -v clash &> /dev/null; then
    echo -e "\n${GREEN}检测到 clash，正在启动...${NC}"
    clash -f "$PROXY_CONFIG" -d /tmp/clash
else
    echo -e "\n${YELLOW}未检测到 clash/mihomo 客户端${NC}"
    echo -e "请手动启动代理客户端，使用配置文件: $PROXY_CONFIG"
fi

echo -e "\n${GREEN}代理配置完成！${NC}"
echo -e "${YELLOW}提示: 使用 'source scripts/start_proxy.sh' 来在当前终端生效${NC}"
