#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
XXTUI数据收集器
定时从指定URL获取数据，增量写入数据库，并提供查询功能
支持MongoDB和SQLite两种存储方式
"""

import os
import json
import time
import logging
import datetime
import requests
import schedule
import pandas as pd
import sqlite3
from pymongo import MongoClient
from dateutil import parser
from collections import defaultdict

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("xxtui_collector.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("xxtui_collector")

class XXTUIDataCollector:
    def __init__(self, storage_type="sqlite", mongo_uri="mongodb://localhost:27017/"):
        """
        初始化XXTUI数据收集器
        :param storage_type: 存储类型 (sqlite 或 mongodb)
        :param mongo_uri: MongoDB连接URI
        """
        self.base_url = "https://www.xxtui.com/xxtui/history/406cd663b791130b"
        self.storage_type = storage_type.lower()
        self.use_mongodb = self.storage_type == "mongodb"
        
        # 尝试连接MongoDB或使用SQLite
        try:
            if self.use_mongodb:
                self.mongo_client = MongoClient(mongo_uri)
                self.db = self.mongo_client["xxtui_data"]
                self.collection = self.db["message_history"]
                # 创建索引以提高查询性能
                self.collection.create_index("msgId", unique=True)
                self.collection.create_index("createTime")
                self.collection.create_index("content")
                self.collection.create_index("from")
                self.collection.create_index("channel")
                logger.info("成功连接到MongoDB")
            else:
                # 使用SQLite作为备选
                self.db_file = "xxtui_data.db"
                self.conn = None
                self._init_sqlite()
                logger.info(f"使用SQLite存储，数据库文件: {self.db_file}")
        except Exception as e:
            logger.error(f"初始化数据库失败: {str(e)}")
            logger.info("切换到SQLite存储")
            self.use_mongodb = False
            self.db_file = "xxtui_data.db"
            self.conn = None
            self._init_sqlite()
    
    def _init_sqlite(self):
        """
        初始化SQLite数据库
        """
        try:
            self.conn = sqlite3.connect(self.db_file)
            cursor = self.conn.cursor()
            # 创建消息历史表
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS message_history (
                    msgId TEXT PRIMARY KEY,
                    channel TEXT,
                    content TEXT,
                    createTime INTEGER,
                    createTime_dt TEXT,
                    "from" TEXT,
                    response TEXT,
                    response_parsed TEXT,
                    sourceType TEXT,
                    insert_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            # 创建索引
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_createTime ON message_history(createTime)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_content ON message_history(content)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_from ON message_history(\"from\")")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_channel ON message_history(channel)")
            self.conn.commit()
        except Exception as e:
            logger.error(f"初始化SQLite数据库失败: {str(e)}")
            if self.conn:
                self.conn.close()
            self.conn = None
    
    def fetch_data(self, page=1, page_size=10):
        """
        从API获取数据
        :param page: 页码
        :param page_size: 每页大小
        :return: 获取的数据列表
        """
        try:
            url = f"{self.base_url}?currPage={page}&pageSize={page_size}"
            logger.info(f"正在获取数据: {url}")
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            if data.get("code") == 0:
                logger.info(f"成功获取到 {len(data.get('data', []))} 条数据")
                return data.get("data", []), data.get("hasNext", False)
            else:
                logger.error(f"API返回错误: {data.get('msg')}")
                return [], False
        except Exception as e:
            logger.error(f"获取数据时出错: {str(e)}")
            return [], False
    
    def incremental_update(self):
        """
        增量更新数据到数据库
        """
        logger.info("开始增量更新数据...")
        page = 1
        page_size = 50  # 增大页面大小以减少API调用次数
        new_count = 0
        update_count = 0
        
        try:
            while True:
                data, has_next = self.fetch_data(page, page_size)
                
                for item in data:
                    # 标准化时间戳
                    if isinstance(item.get("createTime"), int):
                        # 转换时间戳为日期时间对象
                        item["createTime_dt"] = datetime.datetime.fromtimestamp(item["createTime"]).isoformat()
                    
                    # 尝试解析response字段
                    if "response" in item and isinstance(item["response"], str):
                        try:
                            item["response_parsed"] = json.dumps(json.loads(item["response"]))
                        except:
                            item["response_parsed"] = item["response"]
                    
                    # 根据存储类型选择不同的存储方式
                    if self.use_mongodb:
                        # MongoDB存储
                        result = self.collection.update_one(
                            {"msgId": item["msgId"]},
                            {"$set": item},
                            upsert=True
                        )
                        
                        if result.upserted_id:
                            new_count += 1
                        elif result.modified_count > 0:
                            update_count += 1
                    else:
                        # SQLite存储
                        if self.conn:
                            try:
                                cursor = self.conn.cursor()
                                # 检查是否已存在
                                cursor.execute("SELECT msgId FROM message_history WHERE msgId = ?", (item["msgId"],))
                                exists = cursor.fetchone() is not None
                                
                                if exists:
                                    # 更新现有记录
                                    fields = []
                                    values = []
                                    for key, value in item.items():
                                        if key != "msgId":
                                            fields.append(f"{key} = ?")
                                            values.append(value)
                                    values.append(item["msgId"])
                                    
                                    sql = f"UPDATE message_history SET {', '.join(fields)} WHERE msgId = ?"
                                    cursor.execute(sql, values)
                                    if cursor.rowcount > 0:
                                        update_count += 1
                                else:
                                    # 插入新记录
                                    keys = ', '.join(item.keys())
                                    placeholders = ', '.join(['?' for _ in item.keys()])
                                    sql = f"INSERT INTO message_history ({keys}) VALUES ({placeholders})"
                                    cursor.execute(sql, tuple(item.values()))
                                    new_count += 1
                                    
                                self.conn.commit()
                            except Exception as e:
                                logger.error(f"SQLite操作错误: {str(e)}")
                                self.conn.rollback()
                
                logger.info(f"第 {page} 页处理完成，新增: {new_count}, 更新: {update_count}")
                
                if not has_next:
                    break
                
                page += 1
                # 添加延迟避免请求过快
                time.sleep(1)
            
            logger.info(f"增量更新完成，共新增 {new_count} 条，更新 {update_count} 条")
        except Exception as e:
            logger.error(f"增量更新时出错: {str(e)}")
    
    def analyze_content_trends(self):
        """
        分析内容趋势
        :return: 分析结果
        """
        try:
            # 获取所有数据
            if self.use_mongodb:
                data = list(self.collection.find())
            else:
                if self.conn:
                    cursor = self.conn.cursor()
                    cursor.execute("SELECT * FROM message_history")
                    columns = [desc[0] for desc in cursor.description]
                    data = []
                    for row in cursor.fetchall():
                        data.append(dict(zip(columns, row)))
                else:
                    data = []
            
            if not data:
                logger.warning("没有找到数据进行分析")
                return None
            
            df = pd.DataFrame(data)
            
            # 提取content类型
            df["content_type"] = df["content"].str.extract(r'\[(.*?)\]', expand=False)
            
            # 按内容类型分组统计
            type_counts = df["content_type"].value_counts().to_dict()
            
            # 按小时统计活动
            if not df.empty:
                if self.use_mongodb and 'createTime_dt' in df and not pd.api.types.is_string_dtype(df['createTime_dt']):
                    df["hour"] = df["createTime_dt"].dt.hour
                elif not self.use_mongodb and 'createTime_dt' in df:
                    df["hour"] = pd.to_datetime(df["createTime_dt"]).dt.hour
                else:
                    df["hour"] = 0
                hourly_activity = df["hour"].value_counts().sort_index().to_dict()
            else:
                hourly_activity = {}
            
            # 按来源统计
            source_counts = df["from"].value_counts().to_dict() if "from" in df else {}
            
            return {
                "type_counts": type_counts,
                "hourly_activity": hourly_activity,
                "source_counts": source_counts,
                "total_records": len(data),
                "storage_type": "MongoDB" if self.use_mongodb else "SQLite"
            }
        except Exception as e:
            logger.error(f"分析内容趋势时出错: {str(e)}")
            return None
    
    def query_by_params(self, start_time=None, end_time=None, content_type=None, 
                        source=None, channel=None, limit=100, skip=0):
        """
        按条件查询数据
        :param start_time: 开始时间
        :param end_time: 结束时间
        :param content_type: 内容类型，如 "group.start"
        :param source: 来源，如 "Better原神"
        :param channel: 渠道，如 "WX_MP"
        :param limit: 返回记录数限制
        :param skip: 跳过记录数
        :return: 查询结果
        """
        try:
            if self.use_mongodb:
                # MongoDB查询
                query = {}
                
                # 时间范围查询
                if start_time:
                    if isinstance(start_time, str):
                        start_time = parser.parse(start_time)
                    query["createTime_dt"] = {"$gte": start_time}
                
                if end_time:
                    if isinstance(end_time, str):
                        end_time = parser.parse(end_time)
                    if "createTime_dt" in query:
                        query["createTime_dt"]["$lte"] = end_time
                    else:
                        query["createTime_dt"] = {"$lte": end_time}
                
                # 内容类型查询
                if content_type:
                    query["content"] = {"$regex": f"\\[{content_type}\\]", "$options": "i"}
                
                # 来源查询
                if source:
                    query["from"] = source
                
                # 渠道查询
                if channel:
                    query["channel"] = channel
                
                results = list(self.collection.find(query).sort("createTime", -1).limit(limit).skip(skip))
                count = self.collection.count_documents(query)
                
                return {
                    "results": results,
                    "total_count": count,
                    "returned_count": len(results),
                    "query": query,
                    "storage_type": "MongoDB"
                }
            else:
                # SQLite查询
                if not self.conn:
                    return {"results": [], "total_count": 0, "returned_count": 0, "error": "数据库连接未初始化"}
                
                where_clauses = []
                params = []
                
                # 时间范围查询
                if start_time:
                    if isinstance(start_time, str):
                        start_time = parser.parse(start_time).isoformat()
                    else:
                        start_time = start_time.isoformat()
                    where_clauses.append("createTime_dt >= ?")
                    params.append(start_time)
                
                if end_time:
                    if isinstance(end_time, str):
                        end_time = parser.parse(end_time).isoformat()
                    else:
                        end_time = end_time.isoformat()
                    where_clauses.append("createTime_dt <= ?")
                    params.append(end_time)
                
                # 内容类型查询
                if content_type:
                    where_clauses.append("content LIKE ?")
                    params.append(f"%[{content_type}]%")
                
                # 来源查询
                if source:
                    where_clauses.append('"from" = ?')
                    params.append(source)
                
                # 渠道查询
                if channel:
                    where_clauses.append("channel = ?")
                    params.append(channel)
                
                # 构建SQL查询
                where_sql = " WHERE " + " AND ".join(where_clauses) if where_clauses else ""
                
                # 获取总数
                count_sql = f"SELECT COUNT(*) FROM message_history{where_sql}"
                cursor = self.conn.cursor()
                cursor.execute(count_sql, params)
                count = cursor.fetchone()[0]
                
                # 获取结果
                query_params = params.copy()
                query_params.extend([limit, skip])
                data_sql = f"SELECT * FROM message_history{where_sql} ORDER BY createTime DESC LIMIT ? OFFSET ?"
                cursor.execute(data_sql, query_params)
                
                columns = [desc[0] for desc in cursor.description]
                results = []
                for row in cursor.fetchall():
                    results.append(dict(zip(columns, row)))
                
                return {
                    "results": results,
                    "total_count": count,
                    "returned_count": len(results),
                    "query": where_clauses,
                    "storage_type": "SQLite"
                }
        except Exception as e:
            logger.error(f"查询数据时出错: {str(e)}")
            return {"results": [], "total_count": 0, "returned_count": 0, "error": str(e)}
    
    def __del__(self):
        """
        析构函数，清理资源
        """
        try:
            if self.use_mongodb and hasattr(self, 'mongo_client'):
                self.mongo_client.close()
            elif not self.use_mongodb and hasattr(self, 'conn') and self.conn:
                self.conn.close()
        except:
            pass
    
    def start_scheduler(self, interval_minutes=30):
        """
        启动定时任务
        :param interval_minutes: 执行间隔（分钟）
        """
        logger.info(f"启动定时任务，每 {interval_minutes} 分钟执行一次数据更新")
        schedule.every(interval_minutes).minutes.do(self.incremental_update)
        
        # 立即执行一次
        self.incremental_update()
        
        # 持续运行
        try:
            while True:
                schedule.run_pending()
                time.sleep(60)  # 每分钟检查一次
        except KeyboardInterrupt:
            logger.info("定时任务已停止")
        except Exception as e:
            logger.error(f"定时任务运行出错: {str(e)}")

def main():
    """
    主函数，提供命令行交互界面
    """
    print("==== XXTUI数据收集器 ====")
    print("请选择存储方式:")
    print("1. SQLite (推荐，无需额外安装)")
    print("2. MongoDB (需要MongoDB服务)")
    
    storage_choice = input("请选择 (1-2，默认1): ")
    
    if storage_choice == "2":
        mongo_uri = input("请输入MongoDB连接URI (默认: mongodb://localhost:27017/): ") or "mongodb://localhost:27017/"
        collector = XXTUIDataCollector(storage_type="mongodb", mongo_uri=mongo_uri)
    else:
        collector = XXTUIDataCollector(storage_type="sqlite")
    
    print(f"\n已选择存储方式: {'MongoDB' if collector.use_mongodb else 'SQLite'}")
    
    print("==== XXTUI数据收集器 ====")
    print("1. 立即更新数据")
    print("2. 启动定时更新")
    print("3. 查询数据")
    print("4. 分析数据趋势")
    print("0. 退出")
    
    while True:
        choice = input("请选择操作 (0-4): ")
        
        if choice == "1":
            collector.incremental_update()
        elif choice == "2":
            try:
                interval = int(input("请输入更新间隔（分钟）: "))
                collector.start_scheduler(interval)
            except ValueError:
                print("请输入有效的数字")
        elif choice == "3":
            print("\n==== 查询数据 ====")
            start_time = input("开始时间 (YYYY-MM-DD HH:MM:SS，可选): ") or None
            end_time = input("结束时间 (YYYY-MM-DD HH:MM:SS，可选): ") or None
            content_type = input("内容类型 (如 group.start，可选): ") or None
            source = input("来源 (如 Better原神，可选): ") or None
            channel = input("渠道 (如 WX_MP，可选): ") or None
            
            try:
                limit = int(input("返回记录数 (默认100): ") or "100")
                skip = int(input("跳过记录数 (默认0): ") or "0")
            except ValueError:
                print("请输入有效的数字，使用默认值")
                limit, skip = 100, 0
            
            results = collector.query_by_params(
                start_time=start_time,
                end_time=end_time,
                content_type=content_type,
                source=source,
                channel=channel,
                limit=limit,
                skip=skip
            )
            
            print(f"\n查询结果: 共 {results['total_count']} 条，返回 {results['returned_count']} 条")
            
            if results['returned_count'] > 0:
                save_option = input("是否保存查询结果到文件？(y/n): ")
                if save_option.lower() == 'y':
                    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
                    filename = f"query_result_{timestamp}.json"
                    with open(filename, 'w', encoding='utf-8') as f:
                        json.dump(results['results'], f, ensure_ascii=False, indent=2, default=str)
                    print(f"结果已保存到: {filename}")
        elif choice == "4":
            print("\n==== 分析数据趋势 ====")
            analysis = collector.analyze_content_trends()
            if analysis:
                print(f"总记录数: {analysis['total_records']}")
                print("\n内容类型统计:")
                for content_type, count in analysis['type_counts'].items():
                    print(f"  {content_type}: {count}")
                
                print("\n来源统计:")
                for source, count in analysis['source_counts'].items():
                    print(f"  {source}: {count}")
                
                print("\n每小时活动统计:")
                for hour in sorted(analysis['hourly_activity'].keys()):
                    print(f"  {hour}点: {analysis['hourly_activity'][hour]}")
        elif choice == "0":
            print("感谢使用，再见！")
            break
        else:
            print("无效的选择，请重新输入")

if __name__ == "__main__":
    main()