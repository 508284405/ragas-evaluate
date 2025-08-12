#!/usr/bin/env python3
"""
RAG评估聚合任务
定期执行小时级和日级数据聚合
"""

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Optional
import aiomysql
import yaml

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class AggregationJob:
    """聚合任务执行器"""
    
    def __init__(self, config: dict):
        self.config = config
        self.db_config = config['database']
        
    async def get_db_connection(self):
        """获取数据库连接"""
        return await aiomysql.connect(
            host=self.db_config['host'],
            port=self.db_config['port'],
            user=self.db_config['user'],
            password=self.db_config['password'],
            db=self.db_config['database'],
            charset=self.db_config['charset']
        )
    
    async def run_hourly_aggregation(self, target_hour: Optional[datetime] = None):
        """执行小时级聚合"""
        if target_hour is None:
            # 聚合上一个小时的数据
            target_hour = datetime.now().replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
        
        logger.info(f"开始小时级聚合: {target_hour}")
        
        conn = await self.get_db_connection()
        try:
            async with conn.cursor() as cursor:
                # 聚合SQL - 计算各项平均指标
                aggregation_sql = """
                INSERT INTO rag_eval_agg_hourly (
                    bucket, model, retriever_hash, cnt,
                    faithfulness, answer_relevancy, context_precision, context_recall, noise_sensitivity,
                    avg_latency_ms, avg_retrieval_latency_ms, avg_generation_latency_ms,
                    high_quality_cnt, medium_quality_cnt, low_quality_cnt
                )
                SELECT 
                    %s as bucket,
                    model,
                    retriever_hash,
                    COUNT(*) as cnt,
                    
                    AVG(faithfulness) as faithfulness,
                    AVG(answer_relevancy) as answer_relevancy,
                    AVG(context_precision) as context_precision,
                    AVG(context_recall) as context_recall,
                    AVG(noise_sensitivity) as noise_sensitivity,
                    
                    AVG(latency_ms) as avg_latency_ms,
                    AVG(retrieval_latency_ms) as avg_retrieval_latency_ms,
                    AVG(generation_latency_ms) as avg_generation_latency_ms,
                    
                    SUM(CASE WHEN 
                        faithfulness >= 0.85 AND answer_relevancy >= 0.80 AND 
                        context_precision >= 0.70 AND context_recall >= 0.75 
                        THEN 1 ELSE 0 END) as high_quality_cnt,
                    SUM(CASE WHEN 
                        (faithfulness >= 0.70 OR answer_relevancy >= 0.65 OR 
                         context_precision >= 0.55 OR context_recall >= 0.60) AND
                        NOT (faithfulness >= 0.85 AND answer_relevancy >= 0.80 AND 
                             context_precision >= 0.70 AND context_recall >= 0.75)
                        THEN 1 ELSE 0 END) as medium_quality_cnt,
                    SUM(CASE WHEN 
                        faithfulness < 0.70 AND answer_relevancy < 0.65 AND 
                        context_precision < 0.55 AND context_recall < 0.60 
                        THEN 1 ELSE 0 END) as low_quality_cnt
                        
                FROM rag_eval_detail 
                WHERE ts >= %s AND ts < %s 
                GROUP BY model, retriever_hash
                ON DUPLICATE KEY UPDATE
                    cnt = VALUES(cnt),
                    faithfulness = VALUES(faithfulness),
                    answer_relevancy = VALUES(answer_relevancy),
                    context_precision = VALUES(context_precision),
                    context_recall = VALUES(context_recall),
                    noise_sensitivity = VALUES(noise_sensitivity),
                    avg_latency_ms = VALUES(avg_latency_ms),
                    avg_retrieval_latency_ms = VALUES(avg_retrieval_latency_ms),
                    avg_generation_latency_ms = VALUES(avg_generation_latency_ms),
                    high_quality_cnt = VALUES(high_quality_cnt),
                    medium_quality_cnt = VALUES(medium_quality_cnt),
                    low_quality_cnt = VALUES(low_quality_cnt),
                    updated_at = CURRENT_TIMESTAMP
                """
                
                hour_start = target_hour
                hour_end = target_hour + timedelta(hours=1)
                
                await cursor.execute(aggregation_sql, (
                    hour_start, hour_start, hour_end
                ))
                
                affected_rows = cursor.rowcount
                await conn.commit()
                
                logger.info(f"小时级聚合完成: {target_hour}, 影响行数: {affected_rows}")
                
        except Exception as e:
            logger.error(f"小时级聚合失败: {target_hour}, 错误: {e}")
            await conn.rollback()
            raise
        finally:
            conn.close()
    
    async def run_daily_aggregation(self, target_date: Optional[datetime] = None):
        """执行日级聚合"""
        if target_date is None:
            # 聚合昨天的数据
            target_date = (datetime.now() - timedelta(days=1)).date()
        
        logger.info(f"开始日级聚合: {target_date}")
        
        conn = await self.get_db_connection()
        try:
            async with conn.cursor() as cursor:
                # 基于小时聚合数据进行日级聚合
                daily_aggregation_sql = """
                INSERT INTO rag_eval_agg_daily (
                    bucket, model, retriever_hash, cnt,
                    faithfulness, answer_relevancy, context_precision, context_recall, noise_sensitivity,
                    avg_latency_ms, total_requests, successful_requests, failed_requests,
                    quality_score
                )
                SELECT 
                    %s as bucket,
                    model,
                    retriever_hash,
                    SUM(cnt) as cnt,
                    
                    AVG(faithfulness) as faithfulness,
                    AVG(answer_relevancy) as answer_relevancy,
                    AVG(context_precision) as context_precision,
                    AVG(context_recall) as context_recall,
                    AVG(noise_sensitivity) as noise_sensitivity,
                    
                    AVG(avg_latency_ms) as avg_latency_ms,
                    SUM(cnt) as total_requests,
                    SUM(high_quality_cnt + medium_quality_cnt) as successful_requests,
                    SUM(low_quality_cnt) as failed_requests,
                    
                    -- 计算综合质量分数 (加权平均)
                    (AVG(faithfulness) * 0.3 + AVG(answer_relevancy) * 0.3 + 
                     AVG(context_precision) * 0.2 + AVG(context_recall) * 0.2) as quality_score
                     
                FROM rag_eval_agg_hourly 
                WHERE DATE(bucket) = %s
                GROUP BY model, retriever_hash
                ON DUPLICATE KEY UPDATE
                    cnt = VALUES(cnt),
                    faithfulness = VALUES(faithfulness),
                    answer_relevancy = VALUES(answer_relevancy),
                    context_precision = VALUES(context_precision),
                    context_recall = VALUES(context_recall),
                    noise_sensitivity = VALUES(noise_sensitivity),
                    avg_latency_ms = VALUES(avg_latency_ms),
                    total_requests = VALUES(total_requests),
                    successful_requests = VALUES(successful_requests),
                    failed_requests = VALUES(failed_requests),
                    quality_score = VALUES(quality_score),
                    updated_at = CURRENT_TIMESTAMP
                """
                
                await cursor.execute(daily_aggregation_sql, (target_date, target_date))
                
                affected_rows = cursor.rowcount
                await conn.commit()
                
                logger.info(f"日级聚合完成: {target_date}, 影响行数: {affected_rows}")
                
        except Exception as e:
            logger.error(f"日级聚合失败: {target_date}, 错误: {e}")
            await conn.rollback()
            raise
        finally:
            conn.close()
    
    async def cleanup_old_data(self, retention_days: int = 90):
        """清理过期数据"""
        cutoff_date = datetime.now() - timedelta(days=retention_days)
        logger.info(f"开始数据清理: 删除 {cutoff_date} 之前的明细数据")
        
        conn = await self.get_db_connection()
        try:
            async with conn.cursor() as cursor:
                # 删除过期的明细数据
                cleanup_sql = "DELETE FROM rag_eval_detail WHERE ts < %s"
                await cursor.execute(cleanup_sql, (cutoff_date,))
                
                deleted_rows = cursor.rowcount
                await conn.commit()
                
                logger.info(f"数据清理完成: 删除 {deleted_rows} 条明细记录")
                
        except Exception as e:
            logger.error(f"数据清理失败: {e}")
            await conn.rollback()
            raise
        finally:
            conn.close()

async def main():
    """主函数"""
    # 加载配置
    try:
        with open('config.yaml', 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
    except FileNotFoundError:
        logger.error("配置文件 config.yaml 不存在")
        return
    
    # 创建聚合任务实例
    job = AggregationJob(config)
    
    # 根据命令行参数决定执行哪种聚合
    import sys
    if len(sys.argv) > 1:
        job_type = sys.argv[1]
        
        if job_type == "hourly":
            await job.run_hourly_aggregation()
        elif job_type == "daily":
            await job.run_daily_aggregation()
        elif job_type == "cleanup":
            retention_days = int(sys.argv[2]) if len(sys.argv) > 2 else 90
            await job.cleanup_old_data(retention_days)
        else:
            logger.error(f"未知的任务类型: {job_type}")
    else:
        # 默认执行小时级聚合
        await job.run_hourly_aggregation()

if __name__ == "__main__":
    asyncio.run(main())