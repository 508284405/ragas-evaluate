FROM python:3.11-slim

# 设置工作目录
WORKDIR /app

# 设置环境变量
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Nacos配置中心环境变量
ENV NACOS_SERVERS=localhost:8848 \
    NACOS_NAMESPACE=ragas-eval \
    NACOS_GROUP=DEFAULT_GROUP \
    NACOS_DATA_ID=ragas-eval-dev.yaml \
    NACOS_USERNAME= \
    NACOS_PASSWORD= \
    SERVICE_NAME=ragas-eval-worker \
    SERVICE_VERSION=1.0.0 \
    ENVIRONMENT=development

# 服务配置环境变量
ENV HOST=0.0.0.0 \
    PORT=8088 \
    OPENAI_API_KEY= \
    OPENAI_BASE_URL=https://api.openai.com/v1 \
    RAGAS_API_KEY=

# 安装系统依赖
RUN apt-get update && apt-get install -y \
    build-essential \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# 复制requirements文件
COPY requirements.txt .

# 安装Python依赖
RUN pip install --no-cache-dir -r requirements.txt

# 复制应用代码
COPY . .

# 创建日志目录
RUN mkdir -p /var/log/ragas-eval && \
    chown -R root:root /var/log/ragas-eval

# 创建非root用户
RUN groupadd -r appuser && useradd -r -g appuser appuser
RUN chown -R appuser:appuser /app
USER appuser

# 暴露端口
EXPOSE 8088

# 健康检查
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import requests; requests.get('http://localhost:8088/health').raise_for_status()" || exit 1

# 启动命令
CMD ["python", "main.py"]