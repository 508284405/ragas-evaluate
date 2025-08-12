#!/usr/bin/env python3
"""
RAG评估服务
基于FastAPI + RAGAS的评估计算服务
集成Nacos配置中心和服务注册
"""

import asyncio
import logging
import os
import sys
from contextlib import asynccontextmanager
from datetime import datetime
from typing import List, Dict, Any, Optional
import uvicorn
from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, Field
import json
import hashlib
import time
import yaml
from otlp_metrics import initialize_metrics, get_metrics_exporter

# 导入Nacos集成模块
from nacos_config_manager import get_config_manager, get_config
from nacos_service_registry import get_service_registry, register_service, deregister_service

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# 全局变量
service_start_time = datetime.now()
config = {}
metrics_exporter = None
nacos_config_manager = None
nacos_service_registry = None

# 请求和响应模型
class RetrievedContext(BaseModel):
    """检索上下文"""
    doc_id: Optional[str] = None
    text: str
    score: Optional[float] = None
    rank: Optional[int] = None
    source: Optional[str] = None
    chunk_id: Optional[str] = None

class EvalItem(BaseModel):
    """评估项"""
    question: str
    answer: str
    retrieved_contexts: List[RetrievedContext]
    ground_truth: Optional[str] = None
    meta: Optional[Dict[str, Any]] = None

class EvalRequest(BaseModel):
    """评估请求"""
    items: List[EvalItem]
    meta: Optional[Dict[str, Any]] = None

class EvalResult(BaseModel):
    """评估结果"""
    faithfulness: Optional[float] = None
    answer_relevancy: Optional[float] = None
    context_precision: Optional[float] = None
    context_recall: Optional[float] = None
    noise_sensitivity: Optional[float] = None
    meta: Optional[Dict[str, Any]] = None

class AggregateScores(BaseModel):
    """聚合分数"""
    avg_faithfulness: Optional[float] = None
    avg_answer_relevancy: Optional[float] = None
    avg_context_precision: Optional[float] = None
    avg_context_recall: Optional[float] = None
    avg_noise_sensitivity: Optional[float] = None
    total_items: int
    pass_threshold: bool
    failed_metrics: List[str] = Field(default_factory=list)

class EvalResponse(BaseModel):
    """评估响应"""
    results: List[EvalResult]
    aggregate: AggregateScores

class HealthStatus(BaseModel):
    """健康状态"""
    status: str
    version: str
    uptime: str
    config: Dict[str, Any]
    nacos_status: Dict[str, Any]

class ConfigStatus(BaseModel):
    """配置状态"""
    config_info: Dict[str, Any]
    service_status: Dict[str, Any]

# 默认阈值
DEFAULT_THRESHOLDS = {
    "faithfulness": 0.85,
    "answer_relevancy": 0.80,
    "context_precision": 0.70,
    "context_recall": 0.75,
    "noise_sensitivity_max_variance": 0.10
}

class EvaluationService:
    """评估服务"""
    
    def __init__(self):
        self.cache = {}
        self.cache_ttl = 24 * 3600  # 24小时
        
    async def evaluate_batch(self, items: List[EvalItem]) -> EvalResponse:
        """批量评估"""
        logger.info(f"开始批量评估: {len(items)} 项")
        
        results = []
        for item in items:
            result = await self._evaluate_single_item(item)
            results.append(result)
        
        # 计算聚合指标
        aggregate = self._calculate_aggregate(results)
        
        logger.info(f"批量评估完成: 通过阈值={aggregate.pass_threshold}")
        return EvalResponse(results=results, aggregate=aggregate)
    
    async def _evaluate_single_item(self, item: EvalItem) -> EvalResult:
        """评估单个项目"""
        # 生成缓存键
        cache_key = self._generate_cache_key(item)
        
        # 检查缓存
        if cache_key in self.cache:
            cached_result, timestamp = self.cache[cache_key]
            if time.time() - timestamp < self.cache_ttl:
                # 记录缓存命中
                if metrics_exporter:
                    metrics_exporter.increment_cache_hits()
                logger.debug(f"使用缓存结果: {cache_key[:16]}...")
                return cached_result
        
        # 记录缓存未命中
        if metrics_exporter:
            metrics_exporter.increment_cache_misses()
        
        # 模拟评估计算（实际应该使用RAGAS）
        result = await self._compute_metrics(item)
        
        # 缓存结果
        self.cache[cache_key] = (result, time.time())
        
        return result
    
    async def _compute_metrics(self, item: EvalItem) -> EvalResult:
        """计算评估指标"""
        # 这里应该集成RAGAS进行真实的评估
        # 目前使用模拟数据以演示架构
        
        await asyncio.sleep(0.1)  # 模拟计算耗时
        
        # 基于文本长度和内容的简单模拟指标
        question_len = len(item.question)
        answer_len = len(item.answer)
        contexts_count = len(item.retrieved_contexts)
        
        # 从Nacos配置获取阈值
        thresholds = get_config('thresholds', DEFAULT_THRESHOLDS)
        
        # 模拟计算各项指标
        faithfulness = max(0.6, min(1.0, 0.8 + (contexts_count - 3) * 0.05))
        answer_relevancy = max(0.5, min(1.0, 0.75 + question_len / 1000))
        context_precision = max(0.4, min(1.0, 0.7 + contexts_count / 10))
        context_recall = max(0.5, min(1.0, 0.8 if item.ground_truth else 0.6))
        noise_sensitivity = max(0.0, min(1.0, 0.1 + answer_len / 5000))
        
        return EvalResult(
            faithfulness=faithfulness,
            answer_relevancy=answer_relevancy,
            context_precision=context_precision,
            context_recall=context_recall,
            noise_sensitivity=noise_sensitivity
        )
    
    def _generate_cache_key(self, item: EvalItem) -> str:
        """生成缓存键"""
        # 基于问题、答案和上下文生成哈希
        content = {
            "question": item.question,
            "answer": item.answer,
            "contexts": [ctx.text for ctx in item.retrieved_contexts]
        }
        content_str = json.dumps(content, sort_keys=True, ensure_ascii=False)
        return hashlib.md5(content_str.encode()).hexdigest()
    
    def _calculate_aggregate(self, results: List[EvalResult]) -> AggregateScores:
        """计算聚合指标"""
        if not results:
            return AggregateScores(
                total_items=0,
                pass_threshold=False,
                failed_metrics=["no_results"]
            )
        
        # 从Nacos配置获取阈值
        thresholds = get_config('thresholds', DEFAULT_THRESHOLDS)
        
        # 计算平均值
        metrics = {}
        for metric in ["faithfulness", "answer_relevancy", "context_precision", "context_recall", "noise_sensitivity"]:
            values = [getattr(r, metric) for r in results if getattr(r, metric) is not None]
            if values:
                metrics[f"avg_{metric}"] = sum(values) / len(values)
            else:
                metrics[f"avg_{metric}"] = None
        
        # 检查阈值
        failed_metrics = []
        
        if metrics["avg_faithfulness"] is not None and metrics["avg_faithfulness"] < thresholds.get("faithfulness", DEFAULT_THRESHOLDS["faithfulness"]):
            failed_metrics.append("faithfulness")
        
        if metrics["avg_answer_relevancy"] is not None and metrics["avg_answer_relevancy"] < thresholds.get("answer_relevancy", DEFAULT_THRESHOLDS["answer_relevancy"]):
            failed_metrics.append("answer_relevancy")
        
        if metrics["avg_context_precision"] is not None and metrics["avg_context_precision"] < thresholds.get("context_precision", DEFAULT_THRESHOLDS["context_precision"]):
            failed_metrics.append("context_precision")
        
        if metrics["avg_context_recall"] is not None and metrics["avg_context_recall"] < thresholds.get("context_recall", DEFAULT_THRESHOLDS["context_recall"]):
            failed_metrics.append("context_recall")
        
        return AggregateScores(
            avg_faithfulness=metrics["avg_faithfulness"],
            avg_answer_relevancy=metrics["avg_answer_relevancy"],
            avg_context_precision=metrics["avg_context_precision"],
            avg_context_recall=metrics["avg_context_recall"],
            avg_noise_sensitivity=metrics["avg_noise_sensitivity"],
            total_items=len(results),
            pass_threshold=len(failed_metrics) == 0,
            failed_metrics=failed_metrics
        )

# 全局评估服务实例
evaluation_service = EvaluationService()

@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用生命周期管理"""
    logger.info("RAG评估服务启动中...")
    
    # 启动时初始化
    global config, metrics_exporter, nacos_config_manager, nacos_service_registry
    
    try:
        # 初始化Nacos配置管理器
        nacos_config_manager = get_config_manager()
        config = nacos_config_manager.get_config()
        
        # 验证配置
        if not nacos_config_manager.validate_config():
            logger.warning("配置验证失败，使用默认配置")
            config = _get_default_config()
        else:
            logger.info("Nacos配置加载成功")
        
        # 初始化Nacos服务注册
        nacos_service_registry = get_service_registry()
        if nacos_service_registry.register_service():
            logger.info("服务注册到Nacos成功")
        else:
            logger.warning("服务注册到Nacos失败，继续运行")
        
        # 初始化OTLP指标导出器
        try:
            otlp_config = nacos_config_manager.get_otlp_config()
            metrics_exporter = initialize_metrics(otlp_config)
            logger.info("OTLP指标导出器已初始化")
        except Exception as e:
            logger.error(f"初始化OTLP指标导出器失败: {e}")
        
        # 添加配置变更监听器
        nacos_config_manager.add_config_listener("evaluation_service", _on_config_change)
        
        logger.info(f"RAG评估服务已启动: 版本={config.get('service', {}).get('version', '1.0.0')}")
        
    except Exception as e:
        logger.error(f"服务启动失败: {e}")
        # 使用默认配置继续运行
        config = _get_default_config()
    
    yield
    
    # 关闭时清理
    logger.info("RAG评估服务关闭中...")
    
    try:
        # 注销服务
        if nacos_service_registry:
            nacos_service_registry.deregister_service()
            logger.info("服务已从Nacos注销")
        
        # 停止配置监听
        if nacos_config_manager:
            nacos_config_manager.stop_listening()
            logger.info("配置监听已停止")
            
    except Exception as e:
        logger.error(f"服务关闭清理失败: {e}")

def _get_default_config() -> Dict[str, Any]:
    """获取默认配置"""
    return {
        "service": {"version": "1.0.0"},
        "ragas": {"version": "0.1.0"},
        "thresholds": DEFAULT_THRESHOLDS,
        "cache": {"enabled": True, "ttl_seconds": evaluation_service.cache_ttl},
        "otlp": {
            "enabled": True,
            "endpoint": "http://demo.naonao.site:4317",
            "service_name": "ragas-eval-worker"
        }
    }

def _on_config_change(old_config: Dict[str, Any], new_config: Dict[str, Any]):
    """配置变更处理函数"""
    logger.info("检测到配置变更，开始更新...")
    
    global config
    config = new_config
    
    # 更新缓存TTL
    cache_config = new_config.get('cache', {})
    if cache_config.get('enabled', True):
        evaluation_service.cache_ttl = cache_config.get('ttl_seconds', 24 * 3600)
        logger.info(f"缓存TTL已更新: {evaluation_service.cache_ttl}秒")
    
    # 更新日志级别
    logging_config = new_config.get('logging', {})
    if 'level' in logging_config:
        logging.getLogger().setLevel(getattr(logging, logging_config['level'].upper()))
        logger.info(f"日志级别已更新: {logging_config['level']}")
    
    logger.info("配置更新完成")

# 创建FastAPI应用
app = FastAPI(
    title="RAG评估服务",
    description="基于RAGAS的RAG系统评估服务，集成Nacos配置中心",
    version="1.0.0",
    lifespan=lifespan
)

@app.get("/health", response_model=HealthStatus)
async def health_check():
    """健康检查"""
    uptime = datetime.now() - service_start_time
    uptime_str = f"{uptime.days}d {uptime.seconds//3600}h {(uptime.seconds%3600)//60}m"
    
    # 获取Nacos状态
    nacos_status = {}
    if nacos_config_manager:
        nacos_status.update(nacos_config_manager.get_config_info())
    if nacos_service_registry:
        nacos_status.update(nacos_service_registry.get_service_status())
    
    return HealthStatus(
        status="healthy",
        version=config.get("service", {}).get("version", "unknown"),
        uptime=uptime_str,
        config=config,
        nacos_status=nacos_status
    )

@app.get("/config", response_model=ConfigStatus)
async def get_config_status():
    """获取配置状态"""
    config_info = {}
    service_status = {}
    
    if nacos_config_manager:
        config_info = nacos_config_manager.get_config_info()
    
    if nacos_service_registry:
        service_status = nacos_service_registry.get_service_status()
    
    return ConfigStatus(
        config_info=config_info,
        service_status=service_status
    )

@app.post("/config/refresh")
async def refresh_config():
    """手动刷新配置"""
    if nacos_config_manager:
        nacos_config_manager.refresh_config()
        return {"message": "配置刷新成功"}
    else:
        raise HTTPException(status_code=500, detail="配置管理器不可用")

@app.post("/eval", response_model=EvalResponse)
async def evaluate(request: EvalRequest, background_tasks: BackgroundTasks):
    """执行评估"""
    if not request.items:
        # 记录错误指标
        if metrics_exporter:
            metrics_exporter.record_error("invalid_request")
        raise HTTPException(status_code=400, detail="评估项目列表不能为空")
    
    logger.info(f"收到评估请求: {len(request.items)} 项")
    
    # 记录请求指标
    start_time = time.time()
    if metrics_exporter:
        metrics_exporter.increment_requests()
        metrics_exporter.set_active_requests(1)
    
    try:
        result = await evaluation_service.evaluate_batch(request.items)
        
        # 计算处理时间
        processing_time_ms = (time.time() - start_time) * 1000
        
        # 记录成功指标
        if metrics_exporter:
            metrics_exporter.record_batch_evaluation(
                result.results, 
                processing_time_ms,
                {"batch_size": str(len(request.items))}
            )
            metrics_exporter.set_active_requests(-1)  # 减少活跃请求数
        
        # 后台记录指标（这里应该发送到MySQL和OTLP）
        background_tasks.add_task(record_evaluation_metrics, result, processing_time_ms)
        
        return result
        
    except Exception as e:
        # 记录错误指标
        processing_time_ms = (time.time() - start_time) * 1000
        if metrics_exporter:
            metrics_exporter.record_error("evaluation_error")
            metrics_exporter.record_processing_time(processing_time_ms, {"status": "error"})
            metrics_exporter.set_active_requests(-1)  # 减少活跃请求数
        
        logger.error(f"评估失败: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"评估失败: {str(e)}")

async def record_evaluation_metrics(result: EvalResponse, processing_time_ms: float):
    """记录评估指标"""
    try:
        # TODO: 实现MySQL存储
        
        # 记录到日志
        logger.info(f"记录评估指标: 总项数={result.aggregate.total_items}, "
                   f"通过阈值={result.aggregate.pass_threshold}, "
                   f"处理时间={processing_time_ms:.2f}ms")
        
        # 详细的聚合指标日志
        agg = result.aggregate
        logger.info(f"聚合指标: 忠实度={agg.avg_faithfulness:.3f}, "
                   f"相关性={agg.avg_answer_relevancy:.3f}, "
                   f"精确度={agg.avg_context_precision:.3f}, "
                   f"召回度={agg.avg_context_recall:.3f}")
        
    except Exception as e:
        logger.error(f"记录评估指标失败: {e}", exc_info=True)

@app.get("/")
async def root():
    """根路径"""
    return {
        "service": "RAG评估服务",
        "version": config.get("service", {}).get("version", "1.0.0"),
        "status": "运行中",
        "nacos_integrated": nacos_config_manager is not None,
        "endpoints": ["/health", "/config", "/config/refresh", "/eval"]
    }

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8088"))
    host = os.getenv("HOST", "0.0.0.0")
    
    logger.info(f"启动RAG评估服务: {host}:{port}")
    
    uvicorn.run(
        "main:app",
        host=host,
        port=port,
        reload=os.getenv("ENV") == "development",
        log_level="info"
    )