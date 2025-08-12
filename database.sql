-- RAG评估系统数据库表结构
-- 用于存储评估明细和聚合结果

-- 创建数据库（如果不存在）
CREATE DATABASE IF NOT EXISTS ragas_eval DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE ragas_eval;

-- 评估明细表
CREATE TABLE IF NOT EXISTS rag_eval_detail (
    id BIGINT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    event_id VARCHAR(64) NOT NULL COMMENT '事件ID',
    trace_id VARCHAR(64) COMMENT '链路追踪ID',
    ts DATETIME(3) NOT NULL COMMENT '时间戳',
    user_id VARCHAR(64) COMMENT '用户ID',
    question TEXT NOT NULL COMMENT '用户问题',
    answer TEXT COMMENT 'AI答案',
    ground_truth TEXT COMMENT '标准答案',
    
    -- 评估指标
    faithfulness DECIMAL(5,4) COMMENT '忠实度分数',
    answer_relevancy DECIMAL(5,4) COMMENT '答案相关性分数',
    context_precision DECIMAL(5,4) COMMENT '上下文精确度分数',
    context_recall DECIMAL(5,4) COMMENT '上下文召回度分数',
    noise_sensitivity DECIMAL(5,4) COMMENT '噪声敏感度分数',
    
    -- 模型和检索器配置
    model VARCHAR(64) COMMENT 'LLM模型名称',
    model_provider VARCHAR(32) COMMENT '模型提供商',
    model_temperature DECIMAL(3,2) COMMENT '模型温度参数',
    retriever_cfg JSON COMMENT '检索器配置JSON',
    retriever_hash VARCHAR(64) COMMENT '检索器配置哈希',
    
    -- 性能指标
    latency_ms BIGINT COMMENT '总延迟(毫秒)',
    retrieval_latency_ms BIGINT COMMENT '检索延迟(毫秒)',
    generation_latency_ms BIGINT COMMENT '生成延迟(毫秒)',
    
    -- 上下文信息
    retrieved_contexts_count INT COMMENT '检索上下文数量',
    avg_context_score DECIMAL(5,4) COMMENT '平均上下文分数',
    
    -- 原始数据和元数据
    raw JSON COMMENT '原始事件JSON',
    meta JSON COMMENT '元数据',
    
    -- 系统字段
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    
    -- 索引
    KEY idx_ts(ts) COMMENT '时间索引',
    KEY idx_event_id(event_id) COMMENT '事件ID索引',
    KEY idx_trace_id(trace_id) COMMENT '链路追踪ID索引',
    KEY idx_model(model) COMMENT '模型索引',
    KEY idx_user_id(user_id) COMMENT '用户ID索引',
    KEY idx_retriever_hash(retriever_hash) COMMENT '检索器哈希索引',
    KEY idx_created_at(created_at) COMMENT '创建时间索引',
    
    -- 复合索引
    KEY idx_model_ts(model, ts) COMMENT '模型+时间复合索引',
    KEY idx_retriever_ts(retriever_hash, ts) COMMENT '检索器+时间复合索引'
    
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci 
COMMENT='RAG评估明细表';

-- 小时聚合表
CREATE TABLE IF NOT EXISTS rag_eval_agg_hourly (
    bucket DATETIME NOT NULL COMMENT '小时时间桶',
    model VARCHAR(64) NOT NULL COMMENT 'LLM模型名称',
    retriever_hash VARCHAR(64) NOT NULL COMMENT '检索器配置哈希',
    
    -- 统计数量
    cnt INT NOT NULL DEFAULT 0 COMMENT '评估样本数量',
    
    -- 平均指标
    faithfulness DECIMAL(5,4) COMMENT '平均忠实度',
    answer_relevancy DECIMAL(5,4) COMMENT '平均答案相关性',
    context_precision DECIMAL(5,4) COMMENT '平均上下文精确度',
    context_recall DECIMAL(5,4) COMMENT '平均上下文召回度',
    noise_sensitivity DECIMAL(5,4) COMMENT '平均噪声敏感度',
    
    -- 性能指标
    avg_latency_ms DECIMAL(10,2) COMMENT '平均总延迟',
    avg_retrieval_latency_ms DECIMAL(10,2) COMMENT '平均检索延迟',
    avg_generation_latency_ms DECIMAL(10,2) COMMENT '平均生成延迟',
    
    -- 分布统计
    p50_latency_ms BIGINT COMMENT '50分位延迟',
    p95_latency_ms BIGINT COMMENT '95分位延迟',
    p99_latency_ms BIGINT COMMENT '99分位延迟',
    
    -- 质量分布
    high_quality_cnt INT DEFAULT 0 COMMENT '高质量样本数(所有指标>阈值)',
    medium_quality_cnt INT DEFAULT 0 COMMENT '中等质量样本数',
    low_quality_cnt INT DEFAULT 0 COMMENT '低质量样本数',
    
    -- 系统字段
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    
    -- 主键和索引
    PRIMARY KEY (bucket, model, retriever_hash) COMMENT '复合主键',
    KEY idx_bucket(bucket) COMMENT '时间桶索引',
    KEY idx_model_bucket(model, bucket) COMMENT '模型+时间复合索引',
    KEY idx_created_at(created_at) COMMENT '创建时间索引'
    
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci 
COMMENT='RAG评估小时聚合表';

-- 日聚合表
CREATE TABLE IF NOT EXISTS rag_eval_agg_daily (
    bucket DATE NOT NULL COMMENT '日期',
    model VARCHAR(64) NOT NULL COMMENT 'LLM模型名称',
    retriever_hash VARCHAR(64) NOT NULL COMMENT '检索器配置哈希',
    
    -- 统计数量
    cnt INT NOT NULL DEFAULT 0 COMMENT '评估样本数量',
    
    -- 平均指标
    faithfulness DECIMAL(5,4) COMMENT '平均忠实度',
    answer_relevancy DECIMAL(5,4) COMMENT '平均答案相关性',
    context_precision DECIMAL(5,4) COMMENT '平均上下文精确度',
    context_recall DECIMAL(5,4) COMMENT '平均上下文召回度',
    noise_sensitivity DECIMAL(5,4) COMMENT '平均噪声敏感度',
    
    -- 性能指标
    avg_latency_ms DECIMAL(10,2) COMMENT '平均总延迟',
    total_requests BIGINT DEFAULT 0 COMMENT '总请求数',
    successful_requests BIGINT DEFAULT 0 COMMENT '成功请求数',
    failed_requests BIGINT DEFAULT 0 COMMENT '失败请求数',
    
    -- 质量趋势
    quality_score DECIMAL(5,4) COMMENT '综合质量分数',
    quality_trend VARCHAR(10) COMMENT '质量趋势(improving/stable/declining)',
    
    -- 系统字段
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    
    -- 主键和索引
    PRIMARY KEY (bucket, model, retriever_hash) COMMENT '复合主键',
    KEY idx_bucket(bucket) COMMENT '日期索引',
    KEY idx_model_bucket(model, bucket) COMMENT '模型+日期复合索引',
    KEY idx_quality_score(quality_score) COMMENT '质量分数索引'
    
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci 
COMMENT='RAG评估日聚合表';

-- 系统配置表
CREATE TABLE IF NOT EXISTS rag_eval_config (
    id INT PRIMARY KEY AUTO_INCREMENT COMMENT '主键ID',
    config_key VARCHAR(64) NOT NULL UNIQUE COMMENT '配置键',
    config_value TEXT COMMENT '配置值',
    config_type VARCHAR(16) DEFAULT 'string' COMMENT '配置类型',
    description VARCHAR(255) COMMENT '配置描述',
    is_active BOOLEAN DEFAULT TRUE COMMENT '是否启用',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    
    KEY idx_config_key(config_key) COMMENT '配置键索引',
    KEY idx_is_active(is_active) COMMENT '启用状态索引'
    
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci 
COMMENT='RAG评估系统配置表';

-- 初始化默认配置
INSERT INTO rag_eval_config (config_key, config_value, config_type, description) VALUES
('thresholds.faithfulness', '0.85', 'number', '忠实度阈值'),
('thresholds.answer_relevancy', '0.80', 'number', '答案相关性阈值'),
('thresholds.context_precision', '0.70', 'number', '上下文精确度阈值'),
('thresholds.context_recall', '0.75', 'number', '上下文召回度阈值'),
('thresholds.noise_sensitivity_max_variance', '0.10', 'number', '噪声敏感度最大方差'),
('cache.enabled', 'true', 'boolean', '缓存是否启用'),
('cache.ttl_seconds', '86400', 'number', '缓存TTL(秒)'),
('aggregation.enabled', 'true', 'boolean', '聚合任务是否启用'),
('aggregation.batch_size', '1000', 'number', '聚合批次大小'),
('otlp.enabled', 'true', 'boolean', 'OTLP导出是否启用'),
('otlp.endpoint', 'http://demo.naonao.site:4317', 'string', 'OTLP导出端点')
ON DUPLICATE KEY UPDATE 
config_value = VALUES(config_value),
updated_at = CURRENT_TIMESTAMP;

-- 创建数据库用户和权限（可选，根据部署环境调整）
-- CREATE USER 'ragas_user'@'%' IDENTIFIED BY 'ragas_password';
-- GRANT SELECT, INSERT, UPDATE, DELETE ON ragas_eval.* TO 'ragas_user'@'%';
-- FLUSH PRIVILEGES;

-- 查看表结构
SHOW TABLES;
SHOW CREATE TABLE rag_eval_detail;
SHOW CREATE TABLE rag_eval_agg_hourly;