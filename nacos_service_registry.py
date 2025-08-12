#!/usr/bin/env python3
"""
Nacos服务注册和发现
负责服务的注册、心跳、健康检查和发现功能
"""

import asyncio
import json
import logging
import os
import socket
import threading
import time
from typing import Dict, Any, Optional, List
from datetime import datetime
import requests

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

class NacosServiceRegistry:
    """Nacos服务注册和发现管理器"""
    
    def __init__(self,
                 server_addresses: str = "localhost:8848",
                 namespace: str = "ragas-eval",
                 service_name: str = "ragas-eval-worker",
                 service_ip: str = "",
                 service_port: int = 8088,
                 service_metadata: Dict[str, Any] = None,
                 username: str = "",
                 password: str = ""):
        """
        初始化服务注册管理器
        
        Args:
            server_addresses: Nacos服务器地址
            namespace: 命名空间
            service_name: 服务名称
            service_ip: 服务IP地址，为空则自动获取
            service_port: 服务端口
            service_metadata: 服务元数据
            username: Nacos用户名
            password: Nacos密码
        """
        self.server_addresses = server_addresses
        self.namespace = namespace
        self.service_name = service_name
        self.service_ip = service_ip or self._get_local_ip()
        self.service_port = service_port
        self.service_metadata = service_metadata or {}
        self.username = username
        password = password
        
        # 服务状态
        self._registered = False
        self._heartbeat_thread = None
        self._heartbeat_interval = 30  # 30秒心跳间隔
        self._heartbeat_running = False
        
        # 初始化Nacos客户端
        self._nacos_client = None
        self._init_nacos_client()
        
        # 服务实例信息
        self._instance_id = f"{self.service_name}-{self.service_ip}-{self.service_port}"
        
        # 健康检查配置
        self._health_check_url = f"http://{self.service_ip}:{self.service_port}/health"
        self._health_check_interval = 60  # 60秒健康检查间隔
        self._health_check_timeout = 5    # 5秒超时
        
        # 服务发现缓存
        self._service_instances: Dict[str, List[Dict[str, Any]]] = {}
        self._discovery_cache_ttl = 30   # 30秒缓存TTL
        self._last_discovery_time: Dict[str, datetime] = {}
    
    def _init_nacos_client(self):
        """初始化Nacos客户端"""
        if not NACOS_AVAILABLE:
            logger.warning("Nacos客户端不可用，服务注册功能将不可用")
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
    
    def _get_local_ip(self) -> str:
        """获取本地IP地址"""
        try:
            # 尝试连接外部地址来获取本地IP
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            local_ip = s.getsockname()[0]
            s.close()
            return local_ip
        except Exception:
            try:
                # 回退到localhost
                return socket.gethostbyname(socket.gethostname())
            except Exception:
                return "127.0.0.1"
    
    def register_service(self) -> bool:
        """注册服务到Nacos"""
        if not self._nacos_client:
            logger.error("Nacos客户端不可用，无法注册服务")
            return False
        
        try:
            # 构建服务实例信息
            instance_info = {
                "ip": self.service_ip,
                "port": self.service_port,
                "serviceName": self.service_name,
                "instanceId": self._instance_id,
                "weight": 1.0,
                "healthy": True,
                "enabled": True,
                "ephemeral": True,  # 临时实例，服务下线后自动注销
                "metadata": json.dumps(self.service_metadata, ensure_ascii=False)
            }
            
            # 注册服务实例
            success = self._nacos_client.add_naming_instance(
                service_name=self.service_name,
                ip=self.service_ip,
                port=self.service_port,
                instance_id=self._instance_id,
                weight=1.0,
                metadata=json.dumps(self.service_metadata, ensure_ascii=False)
            )
            
            if success:
                self._registered = True
                logger.info(f"服务注册成功: {self.service_name}@{self.service_ip}:{self.service_port}")
                
                # 启动心跳线程
                self._start_heartbeat()
                
                return True
            else:
                logger.error("服务注册失败")
                return False
                
        except Exception as e:
            logger.error(f"服务注册异常: {e}")
            return False
    
    def deregister_service(self) -> bool:
        """从Nacos注销服务"""
        if not self._nacos_client or not self._registered:
            return True
        
        try:
            # 停止心跳
            self._stop_heartbeat()
            
            # 注销服务实例
            success = self._nacos_client.remove_naming_instance(
                service_name=self.service_name,
                ip=self.service_ip,
                port=self.service_port,
                instance_id=self._instance_id
            )
            
            if success:
                self._registered = False
                logger.info(f"服务注销成功: {self.service_name}@{self.service_ip}:{self.service_port}")
                return True
            else:
                logger.error("服务注销失败")
                return False
                
        except Exception as e:
            logger.error(f"服务注销异常: {e}")
            return False
    
    def _start_heartbeat(self):
        """启动心跳线程"""
        if self._heartbeat_running:
            return
        
        self._heartbeat_running = True
        self._heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
        self._heartbeat_thread.start()
        logger.info("心跳线程启动成功")
    
    def _stop_heartbeat(self):
        """停止心跳线程"""
        self._heartbeat_running = False
        if self._heartbeat_thread:
            self._heartbeat_thread.join(timeout=5)
        logger.info("心跳线程停止成功")
    
    def _heartbeat_loop(self):
        """心跳循环"""
        while self._heartbeat_running:
            try:
                if self._registered and self._nacos_client:
                    # 发送心跳
                    success = self._nacos_client.send_heartbeat(
                        service_name=self.service_name,
                        ip=self.service_ip,
                        port=self.service_port,
                        instance_id=self._instance_id
                    )
                    
                    if success:
                        logger.debug("心跳发送成功")
                    else:
                        logger.warning("心跳发送失败")
                        
                        # 尝试重新注册
                        if not self._reregister_service():
                            logger.error("重新注册服务失败")
                
                # 等待下次心跳
                time.sleep(self._heartbeat_interval)
                
            except Exception as e:
                logger.error(f"心跳异常: {e}")
                time.sleep(self._heartbeat_interval)
    
    def _reregister_service(self) -> bool:
        """重新注册服务"""
        try:
            # 先注销
            self._nacos_client.remove_naming_instance(
                service_name=self.service_name,
                ip=self.service_ip,
                port=self.service_port,
                instance_id=self._instance_id
            )
            
            # 再注册
            success = self._nacos_client.add_naming_instance(
                service_name=self.service_name,
                ip=self.service_ip,
                port=self.service_port,
                instance_id=self._instance_id,
                weight=1.0,
                metadata=json.dumps(self.service_metadata, ensure_ascii=False)
            )
            
            if success:
                logger.info("服务重新注册成功")
                return True
            else:
                logger.error("服务重新注册失败")
                return False
                
        except Exception as e:
            logger.error(f"服务重新注册异常: {e}")
            return False
    
    def discover_service(self, service_name: str, force_refresh: bool = False) -> List[Dict[str, Any]]:
        """
        发现服务实例
        
        Args:
            service_name: 服务名称
            force_refresh: 是否强制刷新缓存
            
        Returns:
            服务实例列表
        """
        if not self._nacos_client:
            logger.warning("Nacos客户端不可用，无法发现服务")
            return []
        
        # 检查缓存是否需要刷新
        if not force_refresh and service_name in self._service_instances:
            last_time = self._last_discovery_time.get(service_name)
            if last_time and (datetime.now() - last_time).seconds < self._discovery_cache_ttl:
                return self._service_instances[service_name]
        
        try:
            # 从Nacos获取服务实例
            instances = self._nacos_client.list_naming_instance(
                service_name=service_name
            )
            
            if instances:
                # 解析实例信息
                service_instances = []
                for instance in instances:
                    try:
                        instance_info = {
                            "instanceId": instance.get("instanceId", ""),
                            "ip": instance.get("ip", ""),
                            "port": instance.get("port", 0),
                            "weight": instance.get("weight", 1.0),
                            "healthy": instance.get("healthy", True),
                            "enabled": instance.get("enabled", True),
                            "metadata": json.loads(instance.get("metadata", "{}")) if instance.get("metadata") else {}
                        }
                        service_instances.append(instance_info)
                    except Exception as e:
                        logger.warning(f"解析服务实例信息失败: {e}")
                        continue
                
                # 更新缓存
                self._service_instances[service_name] = service_instances
                self._last_discovery_time[service_name] = datetime.now()
                
                logger.info(f"发现服务 {service_name} 实例: {len(service_instances)} 个")
                return service_instances
            else:
                logger.warning(f"未发现服务实例: {service_name}")
                return []
                
        except Exception as e:
            logger.error(f"服务发现异常: {e}")
            return []
    
    def get_healthy_instances(self, service_name: str) -> List[Dict[str, Any]]:
        """获取健康的服务实例"""
        instances = self.discover_service(service_name)
        return [instance for instance in instances if instance.get("healthy", False)]
    
    def get_service_status(self) -> Dict[str, Any]:
        """获取服务状态信息"""
        return {
            "service_name": self.service_name,
            "service_ip": self.service_ip,
            "service_port": self.service_port,
            "instance_id": self._instance_id,
            "registered": self._registered,
            "heartbeat_running": self._heartbeat_running,
            "nacos_available": NACOS_AVAILABLE,
            "nacos_connected": self._nacos_client is not None,
            "metadata": self.service_metadata
        }
    
    def update_metadata(self, metadata: Dict[str, Any]):
        """更新服务元数据"""
        self.service_metadata.update(metadata)
        
        if self._registered and self._nacos_client:
            try:
                # 更新Nacos中的元数据
                success = self._nacos_client.update_naming_instance(
                    service_name=self.service_name,
                    ip=self.service_ip,
                    port=self.service_port,
                    instance_id=self._instance_id,
                    metadata=json.dumps(self.service_metadata, ensure_ascii=False)
                )
                
                if success:
                    logger.info("服务元数据更新成功")
                else:
                    logger.warning("服务元数据更新失败")
                    
            except Exception as e:
                logger.error(f"更新服务元数据异常: {e}")
    
    def __enter__(self):
        """上下文管理器入口"""
        self.register_service()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        self.deregister_service()


# 全局服务注册管理器实例
_service_registry: Optional[NacosServiceRegistry] = None

def get_service_registry() -> NacosServiceRegistry:
    """获取全局服务注册管理器实例"""
    global _service_registry
    if _service_registry is None:
        # 从环境变量获取配置
        nacos_servers = os.getenv('NACOS_SERVERS', 'localhost:8848')
        nacos_namespace = os.getenv('NACOS_NAMESPACE', 'ragas-eval')
        service_name = os.getenv('SERVICE_NAME', 'ragas-eval-worker')
        service_port = int(os.getenv('SERVICE_PORT', '8088'))
        nacos_username = os.getenv('NACOS_USERNAME', '')
        nacos_password = os.getenv('NACOS_PASSWORD', '')
        
        # 构建服务元数据
        service_metadata = {
            "version": os.getenv('SERVICE_VERSION', '1.0.0'),
            "environment": os.getenv('ENVIRONMENT', 'development'),
            "start_time": datetime.now().isoformat(),
            "pid": os.getpid(),
            "hostname": socket.gethostname()
        }
        
        _service_registry = NacosServiceRegistry(
            server_addresses=nacos_servers,
            namespace=nacos_namespace,
            service_name=service_name,
            service_port=service_port,
            service_metadata=service_metadata,
            username=nacos_username,
            password=nacos_password
        )
    
    return _service_registry

def register_service() -> bool:
    """注册服务的便捷方法"""
    return get_service_registry().register_service()

def deregister_service() -> bool:
    """注销服务的便捷方法"""
    return get_service_registry().deregister_service()

def discover_service(service_name: str, force_refresh: bool = False) -> List[Dict[str, Any]]:
    """发现服务的便捷方法"""
    return get_service_registry().discover_service(service_name, force_refresh)
