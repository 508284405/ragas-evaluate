#!/bin/bash

# RagasEvaluate服务部署脚本
# 集成Nacos配置中心和服务注册

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# 脚本目录
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# 配置文件
ENV_FILE="$SCRIPT_DIR/.env"
DOCKER_COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"

# 日志文件
LOG_FILE="$SCRIPT_DIR/deploy.log"

# 函数：打印带颜色的消息
print_message() {
    local color=$1
    local message=$2
    echo -e "${color}${message}${NC}"
}

# 函数：记录日志
log_message() {
    local message="$1"
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $message" | tee -a "$LOG_FILE"
}

# 函数：检查依赖
check_dependencies() {
    print_message $BLUE "检查系统依赖..."
    
    # 检查Docker
    if ! command -v docker &> /dev/null; then
        print_message $RED "错误: Docker未安装"
        exit 1
    fi
    
    # 检查Docker Compose
    if ! command -v docker-compose &> /dev/null; then
        print_message $RED "错误: Docker Compose未安装"
        exit 1
    fi
    
    # 检查Docker服务状态
    if ! docker info &> /dev/null; then
        print_message $RED "错误: Docker服务未运行"
        exit 1
    fi
    
    print_message $GREEN "依赖检查通过"
}

# 函数：创建环境配置文件
create_env_file() {
    if [ ! -f "$ENV_FILE" ]; then
        print_message $YELLOW "创建环境配置文件..."
        cat > "$ENV_FILE" << EOF
# RagasEvaluate服务环境配置

# OpenAI配置
OPENAI_API_KEY=your_openai_api_key_here
OPENAI_BASE_URL=https://api.openai.com/v1
RAGAS_API_KEY=your_ragas_api_key_here

# 数据库配置
MYSQL_ROOT_PASSWORD=root123
MYSQL_USER=nacos
MYSQL_PASSWORD=nacos123

# Nacos配置
NACOS_USERNAME=
NACOS_PASSWORD=

# 服务配置
SERVICE_NAME=ragas-eval-worker
SERVICE_VERSION=1.0.0
ENVIRONMENT=development
EOF
        print_message $GREEN "环境配置文件已创建: $ENV_FILE"
        print_message $YELLOW "请编辑 $ENV_FILE 文件，设置正确的API密钥"
    else
        print_message $BLUE "环境配置文件已存在: $ENV_FILE"
    fi
}

# 函数：初始化数据库
init_database() {
    print_message $BLUE "初始化数据库..."
    
    # 等待MySQL启动
    print_message $YELLOW "等待MySQL服务启动..."
    sleep 30
    
    # 创建数据库和用户
    docker exec ragas-mysql mysql -uroot -proot123 -e "
        CREATE DATABASE IF NOT EXISTS ragas_eval_dev;
        CREATE DATABASE IF NOT EXISTS ragas_eval_test;
        CREATE DATABASE IF NOT EXISTS ragas_eval_prod;
        
        CREATE USER IF NOT EXISTS 'ragas_user_dev'@'%' IDENTIFIED BY 'ragas_password_dev';
        CREATE USER IF NOT EXISTS 'ragas_user_test'@'%' IDENTIFIED BY 'ragas_password_test';
        CREATE USER IF NOT EXISTS 'ragas_user_prod'@'%' IDENTIFIED BY 'ragas_password_prod';
        
        GRANT ALL PRIVILEGES ON ragas_eval_dev.* TO 'ragas_user_dev'@'%';
        GRANT ALL PRIVILEGES ON ragas_eval_test.* TO 'ragas_user_test'@'%';
        GRANT ALL PRIVILEGES ON ragas_eval_prod.* TO 'ragas_user_prod'@'%';
        
        FLUSH PRIVILEGES;
    " 2>/dev/null || true
    
    print_message $GREEN "数据库初始化完成"
}

# 函数：等待Nacos启动
wait_for_nacos() {
    print_message $BLUE "等待Nacos服务启动..."
    
    local max_attempts=60
    local attempt=1
    
    while [ $attempt -le $max_attempts ]; do
        if curl -s "http://localhost:8848/nacos" &> /dev/null; then
            print_message $GREEN "Nacos服务已启动"
            return 0
        fi
        
        print_message $YELLOW "等待Nacos启动... (尝试 $attempt/$max_attempts)"
        sleep 10
        ((attempt++))
    done
    
    print_message $RED "Nacos服务启动超时"
    return 1
}

# 函数：配置Nacos
configure_nacos() {
    print_message $BLUE "配置Nacos..."
    
    # 等待Nacos启动
    wait_for_nacos
    
    # 创建命名空间
    print_message $YELLOW "创建命名空间..."
    curl -X POST "http://localhost:8848/nacos/v1/console/namespaces" \
        -d "customNamespaceId=ragas-eval&namespaceName=RAG评估服务&namespaceDesc=RAG评估服务配置命名空间" \
        -H "Content-Type: application/x-www-form-urlencoded" 2>/dev/null || true
    
    # 导入配置文件
    print_message $YELLOW "导入配置文件..."
    
    # 开发环境配置
    curl -X POST "http://localhost:8848/nacos/v1/cs/configs" \
        -d "dataId=ragas-eval-dev.yaml&group=DEFAULT_GROUP&content=$(cat $PROJECT_DIR/nacos-config-dev.yaml | base64 -w 0)&type=yaml&namespaceId=ragas-eval" \
        -H "Content-Type: application/x-www-form-urlencoded" 2>/dev/null || true
    
    # 测试环境配置
    curl -X POST "http://localhost:8848/nacos/v1/cs/configs" \
        -d "dataId=ragas-eval-test.yaml&group=DEFAULT_GROUP&content=$(cat $PROJECT_DIR/nacos-config-test.yaml | base64 -w 0)&type=yaml&namespaceId=ragas-eval" \
        -H "Content-Type: application/x-www-form-urlencoded" 2>/dev/null || true
    
    # 生产环境配置
    curl -X POST "http://localhost:8848/nacos/v1/cs/configs" \
        -d "dataId=ragas-eval-prod.yaml&group=DEFAULT_GROUP&content=$(cat $PROJECT_DIR/nacos-config-prod.yaml | base64 -w 0)&type=yaml&namespaceId=ragas-eval" \
        -H "Content-Type: application/x-www-form-urlencoded" 2>/dev/null || true
    
    print_message $GREEN "Nacos配置完成"
}

# 函数：启动服务
start_services() {
    print_message $BLUE "启动服务..."
    
    # 启动基础服务
    docker-compose -f "$DOCKER_COMPOSE_FILE" up -d mysql zookeeper kafka redis nacos
    
    # 初始化数据库
    init_database
    
    # 配置Nacos
    configure_nacos
    
    # 启动RagasEvaluate服务
    docker-compose -f "$DOCKER_COMPOSE_FILE" up -d ragas-eval
    
    print_message $GREEN "所有服务已启动"
}

# 函数：停止服务
stop_services() {
    print_message $BLUE "停止服务..."
    docker-compose -f "$DOCKER_COMPOSE_FILE" down
    print_message $GREEN "服务已停止"
}

# 函数：重启服务
restart_services() {
    print_message $BLUE "重启服务..."
    stop_services
    start_services
}

# 函数：查看服务状态
status_services() {
    print_message $BLUE "服务状态:"
    docker-compose -f "$DOCKER_COMPOSE_FILE" ps
    
    echo ""
    print_message $BLUE "服务日志:"
    docker-compose -f "$DOCKER_COMPOSE_FILE" logs --tail=20
}

# 函数：查看日志
view_logs() {
    local service=${1:-"ragas-eval"}
    print_message $BLUE "查看 $service 服务日志:"
    docker-compose -f "$DOCKER_COMPOSE_FILE" logs -f "$service"
}

# 函数：清理资源
cleanup() {
    print_message $YELLOW "清理资源..."
    docker-compose -f "$DOCKER_COMPOSE_FILE" down -v
    docker system prune -f
    print_message $GREEN "资源清理完成"
}

# 函数：显示帮助信息
show_help() {
    cat << EOF
RagasEvaluate服务部署脚本

用法: $0 [命令]

命令:
    start       启动所有服务
    stop        停止所有服务
    restart     重启所有服务
    status      查看服务状态
    logs [服务] 查看服务日志
    cleanup     清理所有资源
    help        显示此帮助信息

示例:
    $0 start     # 启动所有服务
    $0 logs      # 查看RagasEvaluate服务日志
    $0 logs nacos # 查看Nacos服务日志
    $0 cleanup   # 清理所有资源

服务访问地址:
    - RagasEvaluate服务: http://localhost:8088
    - Nacos控制台: http://localhost:8848/nacos
    - MySQL: localhost:3306
    - Kafka: localhost:9092
    - Redis: localhost:6379

EOF
}

# 主函数
main() {
    log_message "部署脚本开始执行"
    
    # 检查依赖
    check_dependencies
    
    # 创建环境配置文件
    create_env_file
    
    # 解析命令行参数
    case "${1:-start}" in
        start)
            start_services
            ;;
        stop)
            stop_services
            ;;
        restart)
            restart_services
            ;;
        status)
            status_services
            ;;
        logs)
            view_logs "$2"
            ;;
        cleanup)
            cleanup
            ;;
        help|--help|-h)
            show_help
            ;;
        *)
            print_message $RED "未知命令: $1"
            show_help
            exit 1
            ;;
    esac
    
    log_message "部署脚本执行完成"
}

# 执行主函数
main "$@"
