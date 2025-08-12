#!/usr/bin/env python3
"""
Nacos集成测试用例
测试配置管理、服务注册和发现功能
"""

import pytest
import asyncio
import os
import sys
import time
from unittest.mock import Mock, patch, MagicMock

# 添加项目根目录到Python路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from nacos_config_manager import NacosConfigManager, get_config_manager
from nacos_service_registry import NacosServiceRegistry, get_service_registry

class TestNacosConfigManager:
    """Nacos配置管理器测试"""
    
    def setup_method(self):
        """测试前准备"""
        self.config_manager = NacosConfigManager(
            server_addresses="localhost:8848",
            namespace="test-namespace",
            group="TEST_GROUP",
            data_id="test-config.yaml",
            fallback_config_path="test-fallback.yaml"
        )
    
    def test_init_without_nacos(self):
        """测试无Nacos客户端时的初始化"""
        with patch('nacos_config_manager.NACOS_AVAILABLE', False):
            config_manager = NacosConfigManager()
            assert config_manager._nacos_client is None
    
    def test_load_fallback_config(self):
        """测试加载回退配置"""
        # 创建测试配置文件
        test_config = """
        service:
          name: "test-service"
          version: "1.0.0"
        database:
          host: "localhost"
          port: 3306
        """
        
        with open("test-fallback.yaml", "w") as f:
            f.write(test_config)
        
        try:
            # 重新初始化配置管理器
            config_manager = NacosConfigManager(fallback_config_path="test-fallback.yaml")
            
            # 验证配置加载
            assert config_manager.get_config("service.name") == "test-service"
            assert config_manager.get_config("database.port") == 3306
            
        finally:
            # 清理测试文件
            if os.path.exists("test-fallback.yaml"):
                os.remove("test-fallback.yaml")
    
    def test_get_config_methods(self):
        """测试各种配置获取方法"""
        # 模拟配置数据
        self.config_manager._config_cache = {
            "service": {
                "name": "test-service",
                "version": "1.0.0"
            },
            "database": {
                "host": "localhost",
                "port": 3306
            },
            "thresholds": {
                "faithfulness": 0.85
            }
        }
        
        # 测试嵌套键访问
        assert self.config_manager.get_config("service.name") == "test-service"
        assert self.config_manager.get_config("database.port") == 3306
        assert self.config_manager.get_config("thresholds.faithfulness") == 0.85
        
        # 测试默认值
        assert self.config_manager.get_config("nonexistent.key", "default") == "default"
        
        # 测试专用方法
        assert self.config_manager.get_service_config()["name"] == "test-service"
        assert self.config_manager.get_database_config()["host"] == "localhost"
        assert self.config_manager.get_thresholds_config()["faithfulness"] == 0.85
    
    def test_config_validation(self):
        """测试配置验证"""
        # 测试有效配置
        self.config_manager._config_cache = {
            "service": {"name": "test"},
            "database": {"host": "localhost"},
            "kafka": {"bootstrap_servers": "localhost:9092"},
            "ragas": {"version": "0.1.0"},
            "thresholds": {"faithfulness": 0.85},
            "cache": {"enabled": True},
            "otlp": {"enabled": True}
        }
        
        assert self.config_manager.validate_config() is True
        
        # 测试无效配置
        self.config_manager._config_cache = {
            "service": {"name": "test"}
            # 缺少其他必需配置
        }
        
        assert self.config_manager.validate_config() is False
    
    def test_config_listeners(self):
        """测试配置监听器"""
        listener_called = False
        old_config = {"key": "old_value"}
        new_config = {"key": "new_value"}
        
        def test_listener(old_cfg, new_cfg):
            nonlocal listener_called
            listener_called = True
            assert old_cfg == old_config
            assert new_cfg == new_config
        
        # 添加监听器
        self.config_manager.add_config_listener("test", test_listener)
        
        # 模拟配置变更
        self.config_manager._notify_config_change(old_config, new_config)
        
        assert listener_called is True
        
        # 移除监听器
        self.config_manager.remove_config_listener("test")
        assert "test" not in self.config_manager._config_listeners

class TestNacosServiceRegistry:
    """Nacos服务注册测试"""
    
    def setup_method(self):
        """测试前准备"""
        self.service_registry = NacosServiceRegistry(
            server_addresses="localhost:8848",
            namespace="test-namespace",
            service_name="test-service",
            service_port=8080
        )
    
    def test_get_local_ip(self):
        """测试获取本地IP地址"""
        ip = self.service_registry._get_local_ip()
        assert ip is not None
        assert isinstance(ip, str)
        assert ip != ""
    
    def test_service_registration_without_nacos(self):
        """测试无Nacos客户端时的服务注册"""
        with patch('nacos_service_registry.NACOS_AVAILABLE', False):
            service_registry = NacosServiceRegistry()
            assert service_registry.register_service() is False
    
    def test_service_metadata(self):
        """测试服务元数据"""
        metadata = {"version": "1.0.0", "environment": "test"}
        service_registry = NacosServiceRegistry(service_metadata=metadata)
        
        assert service_registry.service_metadata == metadata
        assert service_registry.service_metadata["version"] == "1.0.0"
    
    def test_service_status(self):
        """测试服务状态信息"""
        status = self.service_registry.get_service_status()
        
        assert "service_name" in status
        assert "service_ip" in status
        assert "service_port" in status
        assert "registered" in status
        assert "nacos_available" in status
    
    def test_context_manager(self):
        """测试上下文管理器"""
        with patch.object(self.service_registry, 'register_service', return_value=True), \
             patch.object(self.service_registry, 'deregister_service', return_value=True):
            
            with self.service_registry as registry:
                assert registry == self.service_registry
                assert registry._registered is True

class TestNacosIntegration:
    """Nacos集成测试"""
    
    @pytest.fixture
    def mock_nacos_client(self):
        """模拟Nacos客户端"""
        mock_client = Mock()
        mock_client.get_config.return_value = """
        service:
          name: "test-service"
          version: "1.0.0"
        database:
          host: "localhost"
          port: 3306
        """
        mock_client.add_naming_instance.return_value = True
        mock_client.remove_naming_instance.return_value = True
        mock_client.send_heartbeat.return_value = True
        mock_client.list_naming_instance.return_value = [
            {
                "instanceId": "test-1",
                "ip": "192.168.1.100",
                "port": 8080,
                "weight": 1.0,
                "healthy": True,
                "enabled": True,
                "metadata": "{}"
            }
        ]
        return mock_client
    
    def test_config_manager_with_mock_nacos(self, mock_nacos_client):
        """测试带模拟Nacos的配置管理器"""
        with patch('nacos_config_manager.NACOS_AVAILABLE', True), \
             patch('nacos_config_manager.NacosClient', return_value=mock_nacos_client):
            
            config_manager = NacosConfigManager()
            
            # 验证配置加载
            assert config_manager.get_config("service.name") == "test-service"
            assert config_manager.get_config("database.port") == 3306
    
    def test_service_registry_with_mock_nacos(self, mock_nacos_client):
        """测试带模拟Nacos的服务注册"""
        with patch('nacos_service_registry.NACOS_AVAILABLE', True), \
             patch('nacos_service_registry.NacosClient', return_value=mock_nacos_client):
            
            service_registry = NacosServiceRegistry()
            
            # 测试服务注册
            assert service_registry.register_service() is True
            assert service_registry._registered is True
            
            # 测试服务注销
            assert service_registry.deregister_service() is True
            assert service_registry._registered is False
    
    def test_service_discovery_with_mock_nacos(self, mock_nacos_client):
        """测试带模拟Nacos的服务发现"""
        with patch('nacos_service_registry.NACOS_AVAILABLE', True), \
             patch('nacos_service_registry.NacosClient', return_value=mock_nacos_client):
            
            service_registry = NacosServiceRegistry()
            
            # 测试服务发现
            instances = service_registry.discover_service("test-service")
            assert len(instances) == 1
            assert instances[0]["ip"] == "192.168.1.100"
            assert instances[0]["port"] == 8080
            
            # 测试健康实例过滤
            healthy_instances = service_registry.get_healthy_instances("test-service")
            assert len(healthy_instances) == 1

class TestEnvironmentVariables:
    """环境变量测试"""
    
    def test_nacos_env_vars(self):
        """测试Nacos环境变量"""
        # 设置环境变量
        os.environ['NACOS_SERVERS'] = 'test-server:8848'
        os.environ['NACOS_NAMESPACE'] = 'test-namespace'
        os.environ['NACOS_GROUP'] = 'TEST_GROUP'
        os.environ['NACOS_DATA_ID'] = 'test-config.yaml'
        
        try:
            # 获取配置管理器
            config_manager = get_config_manager()
            
            # 验证环境变量配置
            assert config_manager.server_addresses == 'test-server:8848'
            assert config_manager.namespace == 'test-namespace'
            assert config_manager.group == 'TEST_GROUP'
            assert config_manager.data_id == 'test-config.yaml'
            
        finally:
            # 清理环境变量
            del os.environ['NACOS_SERVERS']
            del os.environ['NACOS_NAMESPACE']
            del os.environ['NACOS_GROUP']
            del os.environ['NACOS_DATA_ID']
    
    def test_service_env_vars(self):
        """测试服务环境变量"""
        # 设置环境变量
        os.environ['SERVICE_NAME'] = 'test-service'
        os.environ['SERVICE_PORT'] = '9090'
        os.environ['ENVIRONMENT'] = 'test'
        
        try:
            # 获取服务注册管理器
            service_registry = get_service_registry()
            
            # 验证环境变量配置
            assert service_registry.service_name == 'test-service'
            assert service_registry.service_port == 9090
            assert service_registry.service_metadata['environment'] == 'test'
            
        finally:
            # 清理环境变量
            del os.environ['SERVICE_NAME']
            del os.environ['SERVICE_PORT']
            del os.environ['ENVIRONMENT']

if __name__ == "__main__":
    # 运行测试
    pytest.main([__file__, "-v"])
