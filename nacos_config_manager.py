#!/usr/bin/env python3
"""
Nacos配置管理器
负责从Nacos配置中心加载配置、监听配置变更、实现热更新
"""

import asyncio
import json
import logging
import os
import yaml
from typing import Dict, Any, Optional, Callable
from datetime import datetime
import threading
import time

try:
    from nacos import NacosClient
    NACOS_AVAILABLE = True
except ImportError:
    try:
        from nacos_sdk_python import NacosClient
        NACOS_AVAILABLE = True
    except ImportError:
        NACOS_AVAILABLE = False

logger = logging.getLogger(__name__)

class NacosConfigManager:
    """Nacos配置管理器"""
    
    def __init__(self, 
                 server_addresses: str = "localhost:8848",
                 namespace: str = "ragas-eval",
                 group: str = "DEFAULT_GROUP",
                 data_id: str = "ragas-eval-dev.yaml",
                 username: str = "",
                 password: str = "",
                 fallback_config_path: str = "config.yaml"):
        """
        初始化Nacos配置管理器
        
        Args:
            server_addresses: Nacos服务器地址，多个用逗号分隔
            namespace: 命名空间
            group: 配置组
            data_id: 配置文件ID
            username: Nacos用户名
            password: Nacos密码
            fallback_config_path: 回退配置文件路径
        """
        self.server_addresses = server_addresses
        self.namespace = namespace
        self.group = group
        self.data_id = data_id
        self.username = username
        self.password = password
        self.fallback_config_path = fallback_config_path
        
        # 配置缓存
        self._config_cache: Dict[str, Any] = {}
        self._config_version = 0
        self._last_update_time = None
        
        # 配置监听器
        self._config_listeners: Dict[str, Callable] = {}
        self._listening = False
        self._listener_thread = None
        
        # 初始化Nacos客户端
        self._nacos_client = None
        self._init_nacos_client()
        
        # 加载初始配置
        self._load_initial_config()
    
    def _init_nacos_client(self):
        """初始化Nacos客户端"""
        if not NACOS_AVAILABLE:
            logger.warning("Nacos客户端不可用，将使用本地配置文件")
            return
        
        try:
            # 解析服务器地址
            servers = []
            for addr in self.server_addresses.split(','):
                addr = addr.strip()
                if ':' in addr:
                    host, port = addr.split(':', 1)
                    servers.append(f"{host}:{port}")
                else:
                    servers.append(f"{addr}:8848")
            
            # 创建Nacos客户端
            self._nacos_client = NacosClient(
                server_addresses=','.join(servers),
                namespace=self.namespace,
                username=self.username if self.username else None,
                password=self.password if self.password else None,
                timeout=10
            )
            logger.info(f"Nacos客户端初始化成功: {','.join(servers)}")
        except Exception as e:
            logger.error(f"Nacos客户端初始化失败: {e}")
            self._nacos_client = None
    
    def _load_initial_config(self):
        """加载初始配置"""
        # 尝试从Nacos加载配置
        if self._nacos_client:
            try:
                config_content = self._nacos_client.get_config(
                    data_id=self.data_id,
                    group=self.group
                )
                if config_content:
                    self._parse_and_cache_config(config_content)
                    logger.info("从Nacos加载配置成功")
                    return
            except Exception as e:
                logger.warning(f"从Nacos加载配置失败: {e}")
        
        # 回退到本地配置文件
        self._load_fallback_config()
    
    def _load_fallback_config(self):
        """加载回退配置文件"""
        try:
            if os.path.exists(self.fallback_config_path):
                with open(self.fallback_config_path, 'r', encoding='utf-8') as f:
                    config_content = f.read()
                self._parse_and_cache_config(config_content)
                logger.info(f"从本地配置文件加载配置: {self.fallback_config_path}")
            else:
                logger.warning(f"本地配置文件不存在: {self.fallback_config_path}")
        except Exception as e:
            logger.error(f"加载本地配置文件失败: {e}")
    
    def _parse_and_cache_config(self, config_content: str):
        """解析并缓存配置"""
        try:
            # 尝试解析YAML
            if config_content.strip().startswith('#'):
                config = yaml.safe_load(config_content)
            else:
                # 尝试解析JSON
                config = json.loads(config_content)
            
            # 更新配置缓存
            old_config = self._config_cache.copy()
            self._config_cache = config
            self._config_version += 1
            self._last_update_time = datetime.now()
            
            # 通知配置变更监听器
            self._notify_config_change(old_config, config)
            
            logger.info(f"配置解析成功，版本: {self._config_version}")
        except Exception as e:
            logger.error(f"配置解析失败: {e}")
            raise
    
    def _notify_config_change(self, old_config: Dict[str, Any], new_config: Dict[str, Any]):
        """通知配置变更监听器"""
        for listener_name, listener_func in self._config_listeners.items():
            try:
                listener_func(old_config, new_config)
                logger.debug(f"配置变更通知成功: {listener_name}")
            except Exception as e:
                logger.error(f"配置变更通知失败 {listener_name}: {e}")
    
    def get_config(self, key: str = None, default: Any = None) -> Any:
        """
        获取配置值
        
        Args:
            key: 配置键，支持点号分隔的嵌套键，如 'database.host'
            default: 默认值
            
        Returns:
            配置值
        """
        if key is None:
            return self._config_cache
        
        # 支持嵌套键访问
        keys = key.split('.')
        value = self._config_cache
        
        try:
            for k in keys:
                value = value[k]
            return value
        except (KeyError, TypeError):
            return default
    
    def get_database_config(self) -> Dict[str, Any]:
        """获取数据库配置"""
        return self.get_config('database', {})
    
    def get_kafka_config(self) -> Dict[str, Any]:
        """获取Kafka配置"""
        return self.get_config('kafka', {})
    
    def get_ragas_config(self) -> Dict[str, Any]:
        """获取RAGAS配置"""
        return self.get_config('ragas', {})
    
    def get_thresholds_config(self) -> Dict[str, Any]:
        """获取阈值配置"""
        return self.get_config('thresholds', {})
    
    def get_cache_config(self) -> Dict[str, Any]:
        """获取缓存配置"""
        return self.get_config('cache', {})
    
    def get_otlp_config(self) -> Dict[str, Any]:
        """获取OTLP配置"""
        return self.get_config('otlp', {})
    
    def get_service_config(self) -> Dict[str, Any]:
        """获取服务配置"""
        return self.get_config('service', {})
    
    def get_security_config(self) -> Dict[str, Any]:
        """获取安全配置"""
        return self.get_config('security', {})
    
    def get_logging_config(self) -> Dict[str, Any]:
        """获取日志配置"""
        return self.get_config('logging', {})
    
    def get_performance_config(self) -> Dict[str, Any]:
        """获取性能配置"""
        return self.get_config('performance', {})
    
    def get_scheduler_config(self) -> Dict[str, Any]:
        """获取调度器配置"""
        return self.get_config('scheduler', {})
    
    def add_config_listener(self, name: str, listener_func: Callable):
        """
        添加配置变更监听器
        
        Args:
            name: 监听器名称
            listener_func: 监听器函数，签名: func(old_config, new_config)
        """
        self._config_listeners[name] = listener_func
        logger.info(f"添加配置监听器: {name}")
    
    def remove_config_listener(self, name: str):
        """移除配置变更监听器"""
        if name in self._config_listeners:
            del self._config_listeners[name]
            logger.info(f"移除配置监听器: {name}")
    
    def start_listening(self):
        """开始监听配置变更"""
        if not self._nacos_client or self._listening:
            return
        
        self._listening = True
        self._listener_thread = threading.Thread(target=self._config_listener_loop, daemon=True)
        self._listener_thread.start()
        logger.info("开始监听Nacos配置变更")
    
    def stop_listening(self):
        """停止监听配置变更"""
        self._listening = False
        if self._listener_thread:
            self._listener_thread.join(timeout=5)
        logger.info("停止监听Nacos配置变更")
    
    def _config_listener_loop(self):
        """配置监听循环"""
        while self._listening:
            try:
                # 检查配置是否有更新
                if self._nacos_client:
                    config_content = self._nacos_client.get_config(
                        data_id=self.data_id,
                        group=self.group
                    )
                    if config_content:
                        # 检查配置是否发生变化
                        current_hash = hash(config_content)
                        cached_hash = hash(str(self._config_cache))
                        
                        if current_hash != cached_hash:
                            logger.info("检测到配置变更，开始更新...")
                            self._parse_and_cache_config(config_content)
                
                # 等待一段时间再检查
                time.sleep(30)  # 30秒检查一次
                
            except Exception as e:
                logger.error(f"配置监听异常: {e}")
                time.sleep(60)  # 异常后等待1分钟再重试
    
    def refresh_config(self):
        """手动刷新配置"""
        if self._nacos_client:
            try:
                config_content = self._nacos_client.get_config(
                    data_id=self.data_id,
                    group=self.group
                )
                if config_content:
                    self._parse_and_cache_config(config_content)
                    logger.info("手动刷新配置成功")
                else:
                    logger.warning("从Nacos获取配置为空")
            except Exception as e:
                logger.error(f"手动刷新配置失败: {e}")
        else:
            logger.warning("Nacos客户端不可用，无法刷新配置")
    
    def get_config_info(self) -> Dict[str, Any]:
        """获取配置信息"""
        return {
            "version": self._config_version,
            "last_update_time": self._last_update_time.isoformat() if self._last_update_time else None,
            "nacos_available": NACOS_AVAILABLE,
            "nacos_connected": self._nacos_client is not None,
            "listening": self._listening,
            "listener_count": len(self._config_listeners),
            "config_keys": list(self._config_cache.keys()) if self._config_cache else []
        }
    
    def validate_config(self) -> bool:
        """验证配置完整性"""
        required_keys = [
            'service', 'database', 'kafka', 'ragas', 
            'thresholds', 'cache', 'otlp'
        ]
        
        for key in required_keys:
            if not self.get_config(key):
                logger.error(f"缺少必需的配置项: {key}")
                return False
        
        logger.info("配置验证通过")
        return True
    
    def __enter__(self):
        """上下文管理器入口"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        self.stop_listening()


# 全局配置管理器实例
_config_manager: Optional[NacosConfigManager] = None

def get_config_manager() -> NacosConfigManager:
    """获取全局配置管理器实例"""
    global _config_manager
    if _config_manager is None:
        # 从环境变量获取Nacos配置
        nacos_servers = os.getenv('NACOS_SERVERS', 'localhost:8848')
        nacos_namespace = os.getenv('NACOS_NAMESPACE', 'ragas-eval')
        nacos_group = os.getenv('NACOS_GROUP', 'DEFAULT_GROUP')
        nacos_data_id = os.getenv('NACOS_DATA_ID', 'ragas-eval-dev.yaml')
        nacos_username = os.getenv('NACOS_USERNAME', '')
        nacos_password = os.getenv('NACOS_PASSWORD', '')
        
        _config_manager = NacosConfigManager(
            server_addresses=nacos_servers,
            namespace=nacos_namespace,
            group=nacos_group,
            data_id=nacos_data_id,
            username=nacos_username,
            password=nacos_password
        )
        
        # 启动配置监听
        _config_manager.start_listening()
    
    return _config_manager

def get_config(key: str = None, default: Any = None) -> Any:
    """获取配置值的便捷方法"""
    return get_config_manager().get_config(key, default)
