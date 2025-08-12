# RAG评估服务 (RagasEvaluate)

基于FastAPI + RAGAS的RAG系统评估计算服务，支持实时事件消费和批量评估，**集成Nacos配置中心和服务注册**。

## 功能特性

- 🚀 **FastAPI框架**: 高性能异步Web服务
- 📊 **RAGAS集成**: 专业的RAG评估指标计算
- 🔄 **Kafka消费**: 实时消费RAG事件进行评估
- 💾 **MySQL存储**: 评估结果持久化和聚合
- 📈 **OTLP观测**: 指标导出到SkyWalking
- ⚡ **智能缓存**: 避免重复计算提升性能
- 🕐 **定时聚合**: 自动化的小时级和日级数据聚合
- 🔧 **Nacos集成**: 动态配置管理和服务注册发现
- 🌍 **多环境支持**: 开发、测试、生产环境配置分离

## 支持的评估指标

- **Faithfulness** (忠实度): 答案是否忠实于检索的上下文
- **Answer Relevancy** (答案相关性): 答案与问题的相关程度
- **Context Precision** (上下文精确度): 检索上下文的精确度
- **Context Recall** (上下文召回度): 检索上下文的召回度
- **Noise Sensitivity** (噪声敏感度): 对噪声的敏感程度

## 快速开始

### 环境要求

- Python 3.11+
- MySQL 8.0+
- Kafka 2.8+
- Redis (可选，用于缓存)
- Nacos 2.2+ (配置中心和服务注册)

### 安装依赖

```bash
pip install -r requirements.txt
```

### 配置服务

#### 方式1: 使用Nacos配置中心 (推荐)

1. 启动Nacos服务器
2. 创建命名空间 `ragas-eval`
3. 导入配置文件:
   - `ragas-eval-dev.yaml` - 开发环境
   - `ragas-eval-test.yaml` - 测试环境
   - `ragas-eval-prod.yaml` - 生产环境

4. 设置环境变量:
```bash
export NACOS_SERVERS=localhost:8848
export NACOS_NAMESPACE=ragas-eval
export NACOS_GROUP=DEFAULT_GROUP
export NACOS_DATA_ID=ragas-eval-dev.yaml
export SERVICE_NAME=ragas-eval-worker
export SERVICE_PORT=8088
export ENVIRONMENT=development
```

#### 方式2: 使用本地配置文件

1. 复制配置文件模板：
```bash
cp config.yaml config.local.yaml
```

2. 修改配置文件中的数据库和Kafka连接信息：
```yaml
database:
  host: "your-mysql-host"
  port: 3306
  user: "ragas_user"
  password: "your-password"
  database: "ragas_eval"

kafka:
  bootstrap_servers: "your-kafka-host:9092"
```

### 初始化数据库

```bash
mysql -h your-mysql-host -u root -p < database.sql
```

### 启动服务

```bash
# 开发模式
python main.py

# 生产模式
uvicorn main:app --host 0.0.0.0 --port 8088 --workers 4
```

### Docker部署

#### 快速部署 (推荐)

使用提供的部署脚本一键启动完整环境：

```bash
# 进入部署目录
cd deploy

# 启动所有服务
./deploy.sh start

# 查看服务状态
./deploy.sh status

# 查看服务日志
./deploy.sh logs ragas-eval

# 停止所有服务
./deploy.sh stop

# 清理资源
./deploy.sh cleanup
```

#### 手动部署

```bash
# 构建镜像
docker build -t ragas-eval-service .

# 运行容器
docker run -d \
  --name ragas-eval \
  -p 8088:8088 \
  -e NACOS_SERVERS=your-nacos-host:8848 \
  -e NACOS_NAMESPACE=ragas-eval \
  -e NACOS_DATA_ID=ragas-eval-dev.yaml \
  -e MYSQL_HOST=your-mysql-host \
  -e MYSQL_USER=ragas_user \
  -e MYSQL_PASSWORD=your-password \
  -e KAFKA_SERVERS=your-kafka-host:9092 \
  ragas-eval-service
```

## Nacos集成特性

### 配置管理

- **动态配置**: 支持运行时配置热更新
- **环境隔离**: 开发、测试、生产环境配置分离
- **配置回退**: Nacos不可用时自动回退到本地配置
- **配置验证**: 启动时验证配置完整性
- **变更监听**: 实时监听配置变更并应用

### 服务注册与发现

- **自动注册**: 服务启动时自动注册到Nacos
- **健康检查**: 定期发送心跳保持服务状态
- **服务发现**: 支持服务实例的自动发现
- **元数据管理**: 服务版本、环境等元信息管理

### 配置结构

```
命名空间: ragas-eval
配置组: DEFAULT_GROUP
配置文件: ragas-eval-{profile}.yaml

环境配置:
├── ragas-eval-dev.yaml    # 开发环境
├── ragas-eval-test.yaml   # 测试环境
└── ragas-eval-prod.yaml   # 生产环境
```

## API接口

### 健康检查

```bash
GET /health
```

响应示例：
```json
{
  "status": "healthy",
  "version": "1.0.0",
  "uptime": "0d 2h 15m",
  "config": {
    "version": "1.0.0",
    "cache_enabled": true,
    "thresholds": {
      "faithfulness": 0.85,
      "answer_relevancy": 0.80,
      "context_precision": 0.70,
      "context_recall": 0.75
    }
  },
  "nacos_status": {
    "nacos_available": true,
    "nacos_connected": true,
    "listening": true,
    "config_version": 1
  }
}
```

### 配置状态

```bash
GET /config
```

获取Nacos配置和服务注册状态信息。

### 配置刷新

```bash
POST /config/refresh
```

手动刷新Nacos配置。

### 批量评估

```bash
POST /eval
```

请求示例：
```json
{
  "items": [
    {
      "question": "什么是RAG？",
      "answer": "RAG是检索增强生成...",
      "retrieved_contexts": [
        {
          "text": "RAG (Retrieval-Augmented Generation) 是一种...",
          "score": 0.92,
          "rank": 1,
          "doc_id": "doc_123"
        }
      ],
      "ground_truth": "RAG是检索增强生成技术..."
    }
  ]
}
```

响应示例：
```json
{
  "results": [
    {
      "faithfulness": 0.89,
      "answer_relevancy": 0.85,
      "context_precision": 0.78,
      "context_recall": 0.82,
      "noise_sensitivity": 0.15
    }
  ],
  "aggregate": {
    "avg_faithfulness": 0.89,
    "avg_answer_relevancy": 0.85,
    "avg_context_precision": 0.78,
    "avg_context_recall": 0.82,
    "avg_noise_sensitivity": 0.15,
    "total_items": 1,
    "pass_threshold": true,
    "failed_metrics": []
  }
}
```

## 数据聚合任务

### 手动执行聚合

```bash
# 小时级聚合
python aggregation_job.py hourly

# 日级聚合
python aggregation_job.py daily

# 数据清理 (保留90天)
python aggregation_job.py cleanup 90
```

### Cron任务配置

```bash
# 编辑crontab
crontab -e

# 添加以下任务
# 每小时5分执行小时聚合
5 * * * * cd /path/to/RagasEvaluate && python aggregation_job.py hourly

# 每天凌晨2点执行日聚合
0 2 * * * cd /path/to/RagasEvaluate && python aggregation_job.py daily

# 每周日凌晨3点清理过期数据
0 3 * * 0 cd /path/to/RagasEvaluate && python aggregation_job.py cleanup 90
```

## 监控和观测

### SkyWalking集成

服务自动向 `http://demo.naonao.site:4317` 导出以下指标：

- `rag.eval.faithfulness` - 忠实度指标
- `rag.eval.answer_relevancy` - 答案相关性指标
- `rag.eval.context_precision` - 上下文精确度指标
- `rag.eval.context_recall` - 上下文召回度指标
- `rag.eval.noise_sensitivity` - 噪声敏感度指标
- `rag.eval.processing_time` - 处理时间
- `rag.eval.items_processed` - 处理项目数

### 日志监控

日志格式：
```
2025-01-12 10:30:45 - ragas-eval - INFO - 收到评估请求: 5 项
2025-01-12 10:30:46 - ragas-eval - INFO - 批量评估完成: 通过阈值=true
2025-01-12 10:30:46 - ragas-eval - INFO - 记录评估指标: 总项数=5, 通过阈值=true
2025-01-12 10:30:47 - nacos-config - INFO - 配置变更通知成功: evaluation_service
```

## 数据库表结构

### 明细表 (rag_eval_detail)
存储每次评估的详细结果和原始数据。

### 小时聚合表 (rag_eval_agg_hourly)
按小时聚合的评估指标，用于性能分析和趋势监控。

### 日聚合表 (rag_eval_agg_daily)
按日聚合的评估指标，用于长期趋势分析。

### 配置表 (rag_eval_config)
系统配置参数，支持动态调整阈值等设置。

## 配置参数

详细的配置参数请参考各环境的Nacos配置文件。主要配置项包括：

- **服务配置**: 端口、调试模式等
- **数据库配置**: MySQL连接参数
- **Kafka配置**: 消费者和主题设置
- **RAGAS配置**: LLM和嵌入模型设置
- **阈值配置**: 各项指标的质量阈值
- **缓存配置**: 缓存策略和TTL设置
- **OTLP配置**: 观测数据导出设置
- **Nacos配置**: 配置中心和服务注册设置

## 故障排除

### 常见问题

1. **服务启动失败**
   - 检查依赖是否完整安装
   - 确认Nacos服务是否可访问
   - 查看详细错误日志

2. **配置加载失败**
   - 检查Nacos连接配置
   - 确认配置文件是否存在
   - 查看配置验证错误信息

3. **服务注册失败**
   - 检查Nacos服务状态
   - 确认网络连接正常
   - 查看服务注册日志

4. **评估结果异常**
   - 检查RAGAS模型配置
   - 确认输入数据格式正确
   - 查看缓存是否影响结果

5. **数据库连接问题**
   - 确认MySQL服务运行正常
   - 检查网络连接和防火墙设置
   - 验证数据库用户权限

### 日志级别调整

通过Nacos配置中心动态调整日志级别：

```yaml
logging:
  level: "DEBUG"  # 设置为DEBUG获取详细日志
```

## 开发和贡献

### 开发环境设置

```bash
# 安装开发依赖
pip install -r requirements.txt
pip install pytest pytest-asyncio black isort flake8

# 代码格式化
black .
isort .

# 代码检查
flake8 .

# 运行测试
pytest

# 运行Nacos集成测试
pytest tests/test_nacos_integration.py -v
```

### 架构说明

- `main.py` - FastAPI应用和接口定义，集成Nacos配置管理
- `nacos_config_manager.py` - Nacos配置管理器
- `nacos_service_registry.py` - Nacos服务注册和发现
- `aggregation_job.py` - 数据聚合任务
- `database.sql` - 数据库表结构
- `nacos-config-*.yaml` - 各环境Nacos配置文件
- `requirements.txt` - Python依赖
- `deploy/` - 部署相关文件
  - `docker-compose.yml` - Docker Compose配置
  - `deploy.sh` - 部署脚本

## 许可证

本项目采用 MIT 许可证。