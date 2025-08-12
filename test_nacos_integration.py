#!/usr/bin/env python3
"""
Nacos集成功能验证脚本
用于验证配置管理、服务注册等核心功能
"""

import os
import sys
import time
import requests
import json
from datetime import datetime

def test_config_manager():
    """测试配置管理器"""
    print("🔧 测试配置管理器...")
    
    try:
        from nacos_config_manager import NacosConfigManager
        
        # 创建配置管理器实例
        config_manager = NacosConfigManager(
            server_addresses="localhost:8848",
            namespace="ragas-eval",
            group="DEFAULT_GROUP",
            data_id="ragas-eval-dev.yaml"
        )
        
        # 获取配置信息
        config_info = config_manager.get_config_info()
        print(f"✅ 配置管理器初始化成功")
        print(f"   - Nacos可用: {config_info['nacos_available']}")
        print(f"   - Nacos连接: {config_info['nacos_connected']}")
        print(f"   - 配置版本: {config_info['version']}")
        
        return True
        
    except Exception as e:
        print(f"❌ 配置管理器测试失败: {e}")
        return False

def test_service_registry():
    """测试服务注册"""
    print("📝 测试服务注册...")
    
    try:
        from nacos_service_registry import NacosServiceRegistry
        
        # 创建服务注册管理器实例
        service_registry = NacosServiceRegistry(
            server_addresses="localhost:8848",
            namespace="ragas-eval",
            service_name="test-service",
            service_port=8089
        )
        
        # 获取服务状态
        service_status = service_registry.get_service_status()
        print(f"✅ 服务注册管理器初始化成功")
        print(f"   - 服务名称: {service_status['service_name']}")
        print(f"   - 服务IP: {service_status['service_ip']}")
        print(f"   - 服务端口: {service_status['service_port']}")
        
        return True
        
    except Exception as e:
        print(f"❌ 服务注册测试失败: {e}")
        return False

def test_health_check():
    """测试健康检查接口"""
    print("🏥 测试健康检查接口...")
    
    try:
        response = requests.get("http://localhost:8088/health", timeout=10)
        if response.status_code == 200:
            data = response.json()
            print(f"✅ 健康检查成功")
            print(f"   - 状态: {data['status']}")
            print(f"   - 版本: {data['version']}")
            print(f"   - 运行时间: {data['uptime']}")
            
            # 检查Nacos状态
            if 'nacos_status' in data:
                nacos_status = data['nacos_status']
                print(f"   - Nacos可用: {nacos_status.get('nacos_available', False)}")
                print(f"   - Nacos连接: {nacos_status.get('nacos_connected', False)}")
            
            return True
        else:
            print(f"❌ 健康检查失败: HTTP {response.status_code}")
            return False
            
    except requests.exceptions.RequestException as e:
        print(f"❌ 健康检查请求失败: {e}")
        return False

def test_config_endpoint():
    """测试配置状态接口"""
    print("⚙️ 测试配置状态接口...")
    
    try:
        response = requests.get("http://localhost:8088/config", timeout=10)
        if response.status_code == 200:
            data = response.json()
            print(f"✅ 配置状态获取成功")
            
            if 'config_info' in data:
                config_info = data['config_info']
                print(f"   - 配置版本: {config_info.get('version', 'N/A')}")
                print(f"   - 监听状态: {config_info.get('listening', False)}")
            
            if 'service_status' in data:
                service_status = data['service_status']
                print(f"   - 服务注册: {service_status.get('registered', False)}")
                print(f"   - 心跳状态: {service_status.get('heartbeat_running', False)}")
            
            return True
        else:
            print(f"❌ 配置状态获取失败: HTTP {response.status_code}")
            return False
            
    except requests.exceptions.RequestException as e:
        print(f"❌ 配置状态请求失败: {e}")
        return False

def test_config_refresh():
    """测试配置刷新接口"""
    print("🔄 测试配置刷新接口...")
    
    try:
        response = requests.post("http://localhost:8088/config/refresh", timeout=10)
        if response.status_code == 200:
            data = response.json()
            print(f"✅ 配置刷新成功: {data.get('message', 'N/A')}")
            return True
        else:
            print(f"❌ 配置刷新失败: HTTP {response.status_code}")
            return False
            
    except requests.exceptions.RequestException as e:
        print(f"❌ 配置刷新请求失败: {e}")
        return False

def test_evaluation_endpoint():
    """测试评估接口"""
    print("📊 测试评估接口...")
    
    try:
        # 准备测试数据
        test_data = {
            "items": [
                {
                    "question": "什么是RAG？",
                    "answer": "RAG是检索增强生成技术，结合了检索和生成的优势。",
                    "retrieved_contexts": [
                        {
                            "text": "RAG (Retrieval-Augmented Generation) 是一种结合检索和生成的AI技术。",
                            "score": 0.95,
                            "rank": 1,
                            "doc_id": "doc_001"
                        }
                    ],
                    "ground_truth": "RAG是检索增强生成技术"
                }
            ]
        }
        
        response = requests.post(
            "http://localhost:8088/eval",
            json=test_data,
            timeout=30
        )
        
        if response.status_code == 200:
            data = response.json()
            print(f"✅ 评估接口测试成功")
            print(f"   - 处理项目数: {data['aggregate']['total_items']}")
            print(f"   - 通过阈值: {data['aggregate']['pass_threshold']}")
            
            if data['results']:
                result = data['results'][0]
                print(f"   - 忠实度: {result.get('faithfulness', 'N/A'):.3f}")
                print(f"   - 相关性: {result.get('answer_relevancy', 'N/A'):.3f}")
            
            return True
        else:
            print(f"❌ 评估接口测试失败: HTTP {response.status_code}")
            if response.text:
                print(f"   错误信息: {response.text}")
            return False
            
    except requests.exceptions.RequestException as e:
        print(f"❌ 评估接口请求失败: {e}")
        return False

def test_nacos_console():
    """测试Nacos控制台访问"""
    print("🌐 测试Nacos控制台访问...")
    
    try:
        response = requests.get("http://localhost:8848/nacos", timeout=10)
        if response.status_code == 200:
            print(f"✅ Nacos控制台访问成功")
            print(f"   - 地址: http://localhost:8848/nacos")
            print(f"   - 默认用户名: nacos")
            print(f"   - 默认密码: nacos")
            return True
        else:
            print(f"❌ Nacos控制台访问失败: HTTP {response.status_code}")
            return False
            
    except requests.exceptions.RequestException as e:
        print(f"❌ Nacos控制台访问失败: {e}")
        return False

def main():
    """主测试函数"""
    print("🚀 RagasEvaluate Nacos集成功能验证")
    print("=" * 50)
    
    # 等待服务启动
    print("⏳ 等待服务启动...")
    time.sleep(5)
    
    # 测试结果统计
    test_results = []
    
    # 执行各项测试
    tests = [
        ("配置管理器", test_config_manager),
        ("服务注册", test_service_registry),
        ("健康检查", test_health_check),
        ("配置状态", test_config_endpoint),
        ("配置刷新", test_config_refresh),
        ("评估接口", test_evaluation_endpoint),
        ("Nacos控制台", test_nacos_console)
    ]
    
    for test_name, test_func in tests:
        print(f"\n{test_name}测试:")
        print("-" * 30)
        
        try:
            result = test_func()
            test_results.append((test_name, result))
        except Exception as e:
            print(f"❌ {test_name}测试异常: {e}")
            test_results.append((test_name, False))
        
        time.sleep(1)  # 测试间隔
    
    # 输出测试结果汇总
    print("\n" + "=" * 50)
    print("📋 测试结果汇总")
    print("=" * 50)
    
    passed = 0
    total = len(test_results)
    
    for test_name, result in test_results:
        status = "✅ 通过" if result else "❌ 失败"
        print(f"{test_name:15} : {status}")
        if result:
            passed += 1
    
    print("-" * 50)
    print(f"总计: {total} 项, 通过: {passed} 项, 失败: {total - passed} 项")
    
    if passed == total:
        print("🎉 所有测试通过！Nacos集成功能正常")
    else:
        print("⚠️ 部分测试失败，请检查相关服务状态")
    
    # 输出访问信息
    print("\n🌍 服务访问信息")
    print("=" * 50)
    print("RagasEvaluate服务: http://localhost:8088")
    print("Nacos控制台:      http://localhost:8848/nacos")
    print("健康检查:         http://localhost:8088/health")
    print("配置状态:         http://localhost:8088/config")
    print("API文档:          http://localhost:8088/docs")

if __name__ == "__main__":
    main()
