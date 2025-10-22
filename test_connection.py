#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
测试MongoDB连接
"""

from pymongo import MongoClient
import logging

# 配置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("connection_test")

def test_mongodb_connection():
    """
    测试MongoDB连接
    """
    try:
        # 连接MongoDB
        client = MongoClient("mongodb://localhost:27017/")
        # 列出所有数据库，验证连接成功
        databases = client.list_database_names()
        logger.info(f"成功连接到MongoDB，可用数据库: {databases}")
        
        # 测试数据库操作
        db = client["test_db"]
        collection = db["test_collection"]
        
        # 插入测试数据
        test_data = {"test": "connection", "timestamp": "now"}
        result = collection.insert_one(test_data)
        logger.info(f"成功插入测试数据，ID: {result.inserted_id}")
        
        # 查询测试数据
        found = collection.find_one({"test": "connection"})
        logger.info(f"成功查询到测试数据: {found}")
        
        # 清理测试数据
        collection.delete_one({"_id": result.inserted_id})
        logger.info("成功清理测试数据")
        
        print("MongoDB连接测试成功！")
        return True
    except Exception as e:
        logger.error(f"MongoDB连接测试失败: {str(e)}")
        print(f"MongoDB连接测试失败: {str(e)}")
        print("请确保MongoDB服务已启动并可访问")
        return False

if __name__ == "__main__":
    test_mongodb_connection()