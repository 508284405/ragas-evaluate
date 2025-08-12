#!/usr/bin/env python3
"""
OTLP指标导出模块
负责将RAG评估指标导出到SkyWalking OAP
"""

import logging
import time
from typing import Dict, Any, Optional
from opentelemetry import metrics
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.metrics import Histogram, Counter, Gauge, MeterProvider
from opentelemetry.sdk.metrics import MeterProvider as SDKMeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource

logger = logging.getLogger(__name__)

class OTLPMetricsExporter:
    """OTLP指标导出器"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config.get('otlp', {})
        self.enabled = self.config.get('enabled', True)
        
        if not self.enabled:
            logger.info("OTLP指标导出已禁用")
            return
        
        self.endpoint = self.config.get('endpoint', 'http://demo.naonao.site:4317')
        self.service_name = self.config.get('service_name', 'ragas-eval-worker')
        self.service_version = self.config.get('service_version', '1.0.0')
        self.environment = self.config.get('environment', 'development')
        
        # 初始化指标导出器
        self._setup_metrics()
        
        logger.info(f"OTLP指标导出器已初始化: endpoint={self.endpoint}, service={self.service_name}")
    
    def _setup_metrics(self):
        """设置指标导出器"""
        try:
            # 创建资源标签
            resource = Resource.create({
                "service.name": self.service_name,
                "service.version": self.service_version,
                "deployment.environment": self.environment,
                "telemetry.sdk.language": "python",
                "telemetry.sdk.name": "opentelemetry",
            })
            
            # 创建OTLP导出器
            otlp_exporter = OTLPMetricExporter(
                endpoint=self.endpoint,
                insecure=True,  # 根据实际情况调整
                timeout=30
            )
            
            # 创建指标读取器
            export_interval = self.config.get('metrics', {}).get('export_interval_millis', 30000)
            reader = PeriodicExportingMetricReader(
                exporter=otlp_exporter,
                export_interval_millis=export_interval
            )
            
            # 设置全局指标提供者
            provider = SDKMeterProvider(
                resource=resource,
                metric_readers=[reader]
            )
            metrics.set_meter_provider(provider)
            
            # 创建仪表
            self.meter = metrics.get_meter(
                "ragas-eval-metrics",
                version=self.service_version
            )
            
            # 初始化指标仪器
            self._create_metrics()
            
        except Exception as e:
            logger.error(f"设置OTLP指标导出器失败: {e}")
            self.enabled = False
    
    def _create_metrics(self):
        """创建指标仪器"""
        # 评估指标 - 使用Histogram记录分布
        self.faithfulness_metric = self.meter.create_histogram(
            name="rag.eval.faithfulness",
            description="RAG评估忠实度指标",
            unit="1"
        )
        
        self.answer_relevancy_metric = self.meter.create_histogram(
            name="rag.eval.answer_relevancy",
            description="RAG评估答案相关性指标",
            unit="1"
        )
        
        self.context_precision_metric = self.meter.create_histogram(
            name="rag.eval.context_precision",
            description="RAG评估上下文精确度指标",
            unit="1"
        )
        
        self.context_recall_metric = self.meter.create_histogram(
            name="rag.eval.context_recall",
            description="RAG评估上下文召回度指标",
            unit="1"
        )
        
        self.noise_sensitivity_metric = self.meter.create_histogram(
            name="rag.eval.noise_sensitivity",
            description="RAG评估噪声敏感度指标",
            unit="1"
        )
        
        # 性能指标
        self.processing_time_metric = self.meter.create_histogram(
            name="rag.eval.processing_time",
            description="RAG评估处理时间",
            unit="ms"
        )
        
        # 计数器指标
        self.items_processed_counter = self.meter.create_counter(
            name="rag.eval.items_processed",
            description="已处理的评估项目数量",
            unit="1"
        )
        
        self.cache_hits_counter = self.meter.create_counter(
            name="rag.eval.cache_hits",
            description="缓存命中次数",
            unit="1"
        )
        
        self.cache_misses_counter = self.meter.create_counter(
            name="rag.eval.cache_misses",
            description="缓存未命中次数",
            unit="1"
        )
        
        self.requests_total_counter = self.meter.create_counter(
            name="rag.eval.requests_total",
            description="评估请求总数",
            unit="1"
        )
        
        self.errors_total_counter = self.meter.create_counter(
            name="rag.eval.errors_total",
            description="评估错误总数",
            unit="1"
        )
        
        # 仪表指标
        self.active_requests_gauge = self.meter.create_up_down_counter(
            name="rag.eval.active_requests",
            description="当前活跃的评估请求数",
            unit="1"
        )
        
        logger.info("OTLP指标仪器创建完成")
    
    def record_evaluation_metrics(self, result: Dict[str, Any], attributes: Optional[Dict[str, str]] = None):
        """记录评估指标"""
        if not self.enabled:
            return
        
        try:
            # 准备标签属性
            attrs = attributes or {}
            
            # 记录各项评估指标
            if 'faithfulness' in result and result['faithfulness'] is not None:
                self.faithfulness_metric.record(result['faithfulness'], attrs)
            
            if 'answer_relevancy' in result and result['answer_relevancy'] is not None:
                self.answer_relevancy_metric.record(result['answer_relevancy'], attrs)
            
            if 'context_precision' in result and result['context_precision'] is not None:
                self.context_precision_metric.record(result['context_precision'], attrs)
            
            if 'context_recall' in result and result['context_recall'] is not None:
                self.context_recall_metric.record(result['context_recall'], attrs)
            
            if 'noise_sensitivity' in result and result['noise_sensitivity'] is not None:
                self.noise_sensitivity_metric.record(result['noise_sensitivity'], attrs)
            
        except Exception as e:
            logger.error(f"记录评估指标失败: {e}")
    
    def record_processing_time(self, duration_ms: float, attributes: Optional[Dict[str, str]] = None):
        """记录处理时间"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            self.processing_time_metric.record(duration_ms, attrs)
        except Exception as e:
            logger.error(f"记录处理时间失败: {e}")
    
    def increment_items_processed(self, count: int = 1, attributes: Optional[Dict[str, str]] = None):
        """增加处理项目计数"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            self.items_processed_counter.add(count, attrs)
        except Exception as e:
            logger.error(f"记录处理项目数失败: {e}")
    
    def increment_cache_hits(self, count: int = 1, attributes: Optional[Dict[str, str]] = None):
        """增加缓存命中计数"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            self.cache_hits_counter.add(count, attrs)
        except Exception as e:
            logger.error(f"记录缓存命中失败: {e}")
    
    def increment_cache_misses(self, count: int = 1, attributes: Optional[Dict[str, str]] = None):
        """增加缓存未命中计数"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            self.cache_misses_counter.add(count, attrs)
        except Exception as e:
            logger.error(f"记录缓存未命中失败: {e}")
    
    def increment_requests(self, count: int = 1, attributes: Optional[Dict[str, str]] = None):
        """增加请求计数"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            self.requests_total_counter.add(count, attrs)
        except Exception as e:
            logger.error(f"记录请求数失败: {e}")
    
    def increment_errors(self, count: int = 1, attributes: Optional[Dict[str, str]] = None):
        """增加错误计数"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            self.errors_total_counter.add(count, attrs)
        except Exception as e:
            logger.error(f"记录错误数失败: {e}")
    
    def set_active_requests(self, count: int, attributes: Optional[Dict[str, str]] = None):
        """设置活跃请求数"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            # Up-down counter需要通过add来调整值
            # 这里简化处理，实际应该跟踪当前值并计算差值
            self.active_requests_gauge.add(count, attrs)
        except Exception as e:
            logger.error(f"记录活跃请求数失败: {e}")
    
    def record_batch_evaluation(self, results: list, processing_time_ms: float, attributes: Optional[Dict[str, str]] = None):
        """记录批量评估指标"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            
            # 记录批量指标
            self.increment_requests(1, attrs)
            self.increment_items_processed(len(results), attrs)
            self.record_processing_time(processing_time_ms, attrs)
            
            # 记录每个结果的评估指标
            for result in results:
                self.record_evaluation_metrics(result.__dict__, attrs)
                
            logger.debug(f"批量评估指标已记录: 项目数={len(results)}, 处理时间={processing_time_ms}ms")
            
        except Exception as e:
            logger.error(f"记录批量评估指标失败: {e}")
    
    def record_error(self, error_type: str = "unknown", attributes: Optional[Dict[str, str]] = None):
        """记录错误指标"""
        if not self.enabled:
            return
        
        try:
            attrs = attributes or {}
            attrs['error_type'] = error_type
            
            self.increment_errors(1, attrs)
            
            logger.debug(f"错误指标已记录: 类型={error_type}")
            
        except Exception as e:
            logger.error(f"记录错误指标失败: {e}")

# 全局指标导出器实例
_metrics_exporter: Optional[OTLPMetricsExporter] = None

def initialize_metrics(config: Dict[str, Any]) -> OTLPMetricsExporter:
    """初始化全局指标导出器"""
    global _metrics_exporter
    
    if _metrics_exporter is None:
        _metrics_exporter = OTLPMetricsExporter(config)
    
    return _metrics_exporter

def get_metrics_exporter() -> Optional[OTLPMetricsExporter]:
    """获取全局指标导出器实例"""
    return _metrics_exporter