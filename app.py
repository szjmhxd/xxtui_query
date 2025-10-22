#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
XXTUI数据收集器Web应用
提供可视化界面和定时任务功能
"""

import os
import json
import time
import logging
import datetime
import requests
import pandas as pd
from flask import Flask, render_template, request, jsonify, redirect, url_for, flash
from flask_sqlalchemy import SQLAlchemy
from flask_bootstrap import Bootstrap
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from flask_wtf import FlaskForm
from wtforms import StringField, IntegerField, BooleanField, SelectField, DateTimeField, SubmitField
from wtforms.validators import DataRequired, Optional
from dateutil import parser

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("xxtui_web.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("xxtui_web")

# 初始化Flask应用
app = Flask(__name__)
app.config['SECRET_KEY'] = 'your-secret-key-change-in-production'
app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///xxtui_web.db'
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

# 初始化扩展
bootstrap = Bootstrap(app)
db = SQLAlchemy(app)

# 添加datetime类到Jinja2环境，让模板可以直接使用
def format_datetime(dt, format='%Y-%m-%d %H:%M:%S'):
    if dt:
        return dt.strftime(format)
    return ''

# 注册全局变量和过滤器
# 注册datetime类而不是模块，这样可以直接使用datetime.fromtimestamp
app.jinja_env.globals.update(datetime=datetime.datetime)
app.jinja_env.filters['format_datetime'] = format_datetime

# 初始化后台调度器
scheduler = BackgroundScheduler()
scheduler.start()

# 全局变量
update_task_id = None
target_content = None
update_running = False
last_update_time = None
update_status = "未开始"
update_count = 0

# 定义数据模型
class MessageHistory(db.Model):
    __tablename__ = 'message_history'
    
    msgId = db.Column(db.String(255), primary_key=True)
    channel = db.Column(db.String(100))
    content = db.Column(db.Text)
    createTime = db.Column(db.Integer)
    createTime_dt = db.Column(db.String(100))
    from_source = db.Column(db.String(100), name='from')
    response = db.Column(db.Text)
    response_parsed = db.Column(db.Text)
    sourceType = db.Column(db.String(100))
    insert_time = db.Column(db.DateTime, default=datetime.datetime.utcnow)

class TaskConfig(db.Model):
    __tablename__ = 'task_config'
    
    id = db.Column(db.Integer, primary_key=True)
    start_time = db.Column(db.DateTime)
    interval_minutes = db.Column(db.Integer)
    target_content = db.Column(db.String(255))
    is_active = db.Column(db.Boolean, default=False)

# 创建数据库表
with app.app_context():
    db.create_all()

# 定义表单类
class TaskConfigForm(FlaskForm):
    start_time = DateTimeField('开始时间', format='%Y-%m-%d %H:%M:%S', validators=[DataRequired()], 
                              render_kw={"placeholder": "YYYY-MM-DD HH:MM:SS"})
    interval_minutes = IntegerField('更新频率（分钟）', validators=[DataRequired(), lambda x: x.data > 0], 
                                  default=30)
    target_content = StringField('目标内容（可选）', validators=[Optional()], 
                               description="当数据中包含此内容时，任务将停止")
    submit = SubmitField('开始任务')

class QueryForm(FlaskForm):
    # 修改为只接受日期格式，不包括时间
    start_time = DateTimeField('开始时间（可选）', format='%Y-%m-%d', validators=[Optional()],
                              render_kw={"placeholder": "YYYY-MM-DD"})
    end_time = DateTimeField('结束时间（可选）', format='%Y-%m-%d', validators=[Optional()],
                            render_kw={"placeholder": "YYYY-MM-DD"})
    content_type = StringField('内容类型（可选）', validators=[Optional()],
                             description="如 group.start, domain.end 等")
    source = StringField('来源（可选）', validators=[Optional()],
                       description="如 Better原神")
    channel = StringField('渠道（可选）', validators=[Optional()],
                        description="如 WX_MP")
    limit = IntegerField('返回记录数', validators=[DataRequired()], default=50)
    submit = SubmitField('查询')

# 数据获取函数
def fetch_data(page=1, page_size=10):
    """
    从API获取数据
    """
    base_url = "https://www.xxtui.com/xxtui/history/406cd663b791130b"
    try:
        url = f"{base_url}?currPage={page}&pageSize={page_size}"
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

# 增量更新函数
def incremental_update():
    """
    增量更新数据到数据库
    """
    global last_update_time, update_count, update_status, target_content, update_running
    
    try:
        logger.info("开始增量更新数据...")
        update_status = "更新中..."
        page = 1
        page_size = 50
        new_count = 0
        target_found = False
        
        while True:
            data, has_next = fetch_data(page, page_size)
            
            for item in data:
                # 标准化时间戳
                if isinstance(item.get("createTime"), int):
                    item["createTime_dt"] = datetime.datetime.fromtimestamp(item["createTime"]).isoformat()
                
                # 尝试解析response字段
                if "response" in item and isinstance(item["response"], str):
                    try:
                        item["response_parsed"] = json.dumps(json.loads(item["response"]))
                    except:
                        item["response_parsed"] = item["response"]
                
                # 检查记录是否已存在
                existing = MessageHistory.query.filter_by(msgId=item["msgId"]).first()
                
                if existing:
                    # 更新现有记录
                    for key, value in item.items():
                        if key != "msgId":
                            if key == "from":
                                setattr(existing, 'from_source', value)
                            else:
                                setattr(existing, key, value)
                else:
                    # 创建新记录
                    message = MessageHistory()
                    for key, value in item.items():
                        if key == "from":
                            setattr(message, 'from_source', value)
                        else:
                            setattr(message, key, value)
                    db.session.add(message)
                    new_count += 1
                
                # 检查是否找到目标内容
                if target_content and item.get("content", "").find(target_content) != -1:
                    logger.info(f"找到目标内容: {target_content}")
                    target_found = True
                    break
            
            db.session.commit()
            update_count += new_count
            logger.info(f"第 {page} 页处理完成，新增: {new_count} 条")
            
            if target_found:
                break
            
            if not has_next:
                break
            
            page += 1
            time.sleep(1)  # 避免请求过快
        
        last_update_time = datetime.datetime.now()
        
        if target_found:
            update_status = f"已完成 - 找到目标内容: {target_content}"
            stop_update_task()
        else:
            update_status = f"更新完成，共新增 {update_count} 条"
            
        logger.info(f"增量更新完成，共新增 {new_count} 条")
        
        return target_found
    except Exception as e:
        db.session.rollback()
        logger.error(f"增量更新时出错: {str(e)}")
        update_status = f"更新失败: {str(e)}"
        return False

# 定时任务管理函数
def start_update_task(start_time, interval_minutes, target=None):
    """
    启动定时更新任务
    """
    global update_task_id, target_content, update_running
    
    # 停止现有任务
    stop_update_task()
    
    target_content = target
    update_running = True
    
    # 计算延迟时间
    now = datetime.datetime.now()
    delay_seconds = (start_time - now).total_seconds()
    
    if delay_seconds <= 0:
        # 如果开始时间已过，立即执行一次
        scheduler.add_job(
            func=incremental_update,
            trigger='date',
            run_date=now,
            id='immediate_update',
            replace_existing=True
        )
        # 然后添加间隔任务
        delay_seconds = 0
    
    # 添加定时任务
    update_task_id = scheduler.add_job(
        func=incremental_update,
        trigger='interval',
        minutes=interval_minutes,
        start_date=start_time,
        id='update_task',
        replace_existing=True
    ).id
    
    # 保存配置到数据库
    config = TaskConfig.query.first()
    if config:
        config.start_time = start_time
        config.interval_minutes = interval_minutes
        config.target_content = target
        config.is_active = True
    else:
        config = TaskConfig(
            start_time=start_time,
            interval_minutes=interval_minutes,
            target_content=target,
            is_active=True
        )
        db.session.add(config)
    db.session.commit()
    
    logger.info(f"定时更新任务已启动，ID: {update_task_id}")
    return update_task_id

def stop_update_task():
    """
    停止定时更新任务
    """
    global update_task_id, update_running
    
    # 移除所有相关任务
    if scheduler.get_job('update_task'):
        scheduler.remove_job('update_task')
    if scheduler.get_job('immediate_update'):
        scheduler.remove_job('immediate_update')
    
    update_task_id = None
    update_running = False
    
    # 更新数据库配置
    config = TaskConfig.query.first()
    if config:
        config.is_active = False
        db.session.commit()
    
    logger.info("定时更新任务已停止")

# 数据分析函数
def analyze_content_trends():
    """
    分析内容趋势
    """
    try:
        # 获取所有数据
        data = MessageHistory.query.all()
        if not data:
            logger.warning("没有找到数据进行分析")
            return None
        
        # 转换为DataFrame
        df_data = []
        for item in data:
            df_data.append({
                'msgId': item.msgId,
                'channel': item.channel,
                'content': item.content,
                'createTime': item.createTime,
                'createTime_dt': item.createTime_dt,
                'from': item.from_source,
                'sourceType': item.sourceType,
                'insert_time': item.insert_time
            })
        
        df = pd.DataFrame(df_data)
        
        # 提取content类型
        df["content_type"] = df["content"].str.extract(r'\[(.*?)\]', expand=False)
        
        # 按内容类型分组统计
        type_counts = df["content_type"].value_counts().to_dict()
        
        # 按小时统计活动
        if not df.empty and 'createTime_dt' in df:
            df["hour"] = pd.to_datetime(df["createTime_dt"]).dt.hour
            hourly_activity = df["hour"].value_counts().sort_index().to_dict()
        else:
            hourly_activity = {}
        
        # 按来源统计
        source_counts = df["from"].value_counts().to_dict() if "from" in df else {}
        
        return {
            "type_counts": type_counts,
            "hourly_activity": hourly_activity,
            "source_counts": source_counts,
            "total_records": len(data)
        }
    except Exception as e:
        logger.error(f"分析内容趋势时出错: {str(e)}")
        return None

# 查询函数
def query_by_params(start_time=None, end_time=None, content_type=None, 
                   source=None, channel=None, limit=100):
    """
    按条件查询数据
    """
    try:
        # 构建查询
        query = MessageHistory.query
        
        # 时间范围查询
        if start_time:
            if isinstance(start_time, str):
                start_time = parser.parse(start_time)
            # 设置为当天的开始时间 (00:00:00)
            start_time = start_time.replace(hour=0, minute=0, second=0, microsecond=0)
            query = query.filter(MessageHistory.createTime_dt >= start_time.isoformat())
        
        if end_time:
            if isinstance(end_time, str):
                end_time = parser.parse(end_time)
            # 设置为当天的结束时间 (23:59:59)
            end_time = end_time.replace(hour=23, minute=59, second=59, microsecond=999999)
            query = query.filter(MessageHistory.createTime_dt <= end_time.isoformat())
        
        # 内容类型查询
        if content_type:
            query = query.filter(MessageHistory.content.like(f"%[{content_type}]%"))
        
        # 来源查询
        if source:
            query = query.filter(MessageHistory.from_source == source)
        
        # 渠道查询
        if channel:
            query = query.filter(MessageHistory.channel == channel)
        
        # 获取总数
        count = query.count()
        
        # 获取结果
        results = query.order_by(MessageHistory.createTime.desc()).limit(limit).all()
        
        # 转换为字典格式
        result_list = []
        for item in results:
            result_list.append({
                'msgId': item.msgId,
                'channel': item.channel,
                'content': item.content,
                'createTime': item.createTime,
                'createTime_dt': item.createTime_dt,
                'from': item.from_source,
                'response': item.response,
                'sourceType': item.sourceType,
                'insert_time': item.insert_time
            })
        
        return {
            "results": result_list,
            "total_count": count,
            "returned_count": len(result_list)
        }
    except Exception as e:
        logger.error(f"查询数据时出错: {str(e)}")
        return {"results": [], "total_count": 0, "returned_count": 0, "error": str(e)}

# Flask路由
@app.route('/')
def index():
    """
    首页
    """
    return render_template('index.html')

@app.route('/dashboard')
def dashboard():
    """
    数据仪表盘
    """
    # 获取分析结果
    analysis = analyze_content_trends()
    
    # 获取最新记录
    latest_records = MessageHistory.query.order_by(MessageHistory.createTime.desc()).limit(10).all()
    
    # 获取任务状态
    config = TaskConfig.query.first()
    
    return render_template('dashboard.html', 
                          analysis=analysis,
                          latest_records=latest_records,
                          config=config,
                          update_running=update_running,
                          last_update_time=last_update_time,
                          update_status=update_status,
                          update_count=update_count)

@app.route('/task_config', methods=['GET', 'POST'])
def task_config():
    """
    任务配置页面
    """
    form = TaskConfigForm()
    
    if form.validate_on_submit():
        start_time = form.start_time.data
        interval_minutes = form.interval_minutes.data
        target = form.target_content.data.strip() if form.target_content.data else None
        
        # 启动任务
        start_update_task(start_time, interval_minutes, target)
        
        flash(f'定时任务已设置！将从 {start_time} 开始，每 {interval_minutes} 分钟更新一次')
        return redirect(url_for('dashboard'))
    
    # 设置默认开始时间为当前时间
    if not form.start_time.data:
        form.start_time.data = datetime.datetime.now()
    
    return render_template('task_config.html', form=form)

@app.route('/stop_task')
def stop_task():
    """
    停止任务
    """
    stop_update_task()
    flash('定时任务已停止')
    return redirect(url_for('dashboard'))

@app.route('/run_now')
def run_now():
    """
    立即运行更新
    """
    global update_count
    update_count = 0  # 重置计数
    incremental_update()
    flash('数据更新已完成')
    return redirect(url_for('dashboard'))

@app.route('/query', methods=['GET', 'POST'])
def query():
    """
    数据查询页面
    """
    form = QueryForm()
    results = None
    query_info = None
    
    if form.validate_on_submit():
        # 执行查询
        results = query_by_params(
            start_time=form.start_time.data,
            end_time=form.end_time.data,
            content_type=form.content_type.data.strip() if form.content_type.data else None,
            source=form.source.data.strip() if form.source.data else None,
            channel=form.channel.data.strip() if form.channel.data else None,
            limit=form.limit.data
        )
        
        query_info = {
            'start_time': form.start_time.data,
            'end_time': form.end_time.data,
            'content_type': form.content_type.data,
            'source': form.source.data,
            'channel': form.channel.data,
            'limit': form.limit.data
        }
    
    return render_template('query.html', form=form, results=results, query_info=query_info)

@app.route('/api/data/stats')
def api_data_stats():
    """
    获取数据统计信息的API
    """
    analysis = analyze_content_trends()
    return jsonify(analysis)

@app.route('/api/data/latest')
def api_data_latest():
    """
    获取最新数据的API
    """
    count = request.args.get('count', 10, type=int)
    records = MessageHistory.query.order_by(MessageHistory.createTime.desc()).limit(count).all()
    
    result = []
    for record in records:
        result.append({
            'msgId': record.msgId,
            'content': record.content,
            'from': record.from_source,
            'createTime': record.createTime,
            'createTime_dt': record.createTime_dt
        })
    
    return jsonify(result)

@app.route('/api/task/status')
def api_task_status():
    """
    获取任务状态的API
    """
    config = TaskConfig.query.first()
    config_data = {
        'start_time': config.start_time.isoformat() if config and config.start_time else None,
        'interval_minutes': config.interval_minutes if config else None,
        'target_content': config.target_content if config else None,
        'is_active': config.is_active if config else False
    } if config else None
    
    return jsonify({
        'running': update_running,
        'last_update_time': last_update_time.isoformat() if last_update_time else None,
        'status': update_status,
        'update_count': update_count,
        'config': config_data
    })

# 创建模板文件夹和文件
def create_templates():
    """
    创建模板文件夹和基本模板文件
    """
    # 确保模板文件夹存在
    templates_dir = os.path.join(os.path.dirname(__file__), 'templates')
    static_dir = os.path.join(os.path.dirname(__file__), 'static')
    
    if not os.path.exists(templates_dir):
        os.makedirs(templates_dir)
    
    if not os.path.exists(static_dir):
        os.makedirs(static_dir)
    
    # 创建基础模板
    base_template = '''{% extends "bootstrap/base.html" %}

{% block title %}XXTUI数据收集器{% endblock %}

{% block head %}
{{ super() }}
<link rel="stylesheet" type="text/css" href="{{ url_for('static', filename='style.css') }}">
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
{% endblock %}

{% block navbar %}
<div class="navbar navbar-inverse" role="navigation">
    <div class="container">
        <div class="navbar-header">
            <button type="button" class="navbar-toggle" data-toggle="collapse" data-target=".navbar-collapse">
                <span class="sr-only">Toggle navigation</span>
                <span class="icon-bar"></span>
                <span class="icon-bar"></span>
                <span class="icon-bar"></span>
            </button>
            <a class="navbar-brand" href="{{ url_for('index') }}">XXTUI数据收集器</a>
        </div>
        <div class="navbar-collapse collapse">
            <ul class="nav navbar-nav">
                <li><a href="{{ url_for('index') }}">首页</a></li>
                <li><a href="{{ url_for('dashboard') }}">数据仪表盘</a></li>
                <li><a href="{{ url_for('task_config') }}">任务配置</a></li>
                <li><a href="{{ url_for('query') }}">数据查询</a></li>
            </ul>
        </div>
    </div>
</div>
{% endblock %}

{% block content %}
<div class="container">
    {% for message in get_flashed_messages() %}
    <div class="alert alert-warning">
        <button type="button" class="close" data-dismiss="alert">&times;</button>
        {{ message }}
    </div>
    {% endfor %}
    
    {% block page_content %}{% endblock %}
</div>
{% endblock %}

{% block scripts %}
{{ super() }}
<script>
// 自动刷新仪表盘数据
function autoRefreshDashboard() {
    if (window.location.pathname === '/dashboard') {
        setTimeout(function() {
            location.reload();
        }, 60000); // 每分钟刷新一次
    }
}

$(document).ready(function() {
    autoRefreshDashboard();
});
</script>
{% endblock %}
'''
    
    # 创建首页模板
    index_template = '''{% extends "base.html" %}

{% block page_content %}
<div class="jumbotron">
    <h1>XXTUI数据收集器</h1>
    <p class="lead">自动化数据收集、分析和可视化工具</p>
    <hr class="my-4">
    <p>本工具可以定时从XXTUI平台获取历史消息数据，支持增量更新，并提供丰富的数据查询和分析功能。</p>
    <a class="btn btn-primary btn-lg" href="{{ url_for('dashboard') }}" role="button">进入仪表盘</a>
    <a class="btn btn-secondary btn-lg" href="{{ url_for('task_config') }}" role="button">配置任务</a>
</div>

<div class="row">
    <div class="col-md-4">
        <div class="card border-primary mb-3" style="max-width: 20rem;">
            <div class="card-header bg-primary text-white">自动化数据收集</div>
            <div class="card-body">
                <h4 class="card-title">定时更新</h4>
                <p class="card-text">设置从指定时间开始，以指定频率自动收集数据，直到找到目标内容。</p>
            </div>
        </div>
    </div>
    
    <div class="col-md-4">
        <div class="card border-success mb-3" style="max-width: 20rem;">
            <div class="card-header bg-success text-white">数据可视化</div>
            <div class="card-body">
                <h4 class="card-title">实时仪表盘</h4>
                <p class="card-text">通过直观的图表展示数据趋势、内容分布和活动时间统计。</p>
            </div>
        </div>
    </div>
    
    <div class="col-md-4">
        <div class="card border-info mb-3" style="max-width: 20rem;">
            <div class="card-header bg-info text-white">高级查询</div>
            <div class="card-body">
                <h4 class="card-title">多维度筛选</h4>
                <p class="card-text">支持按时间范围、内容类型、来源等条件进行灵活的数据查询。</p>
            </div>
        </div>
    </div>
</div>
{% endblock %}
'''
    
    # 创建仪表盘模板
    dashboard_template = '''{% extends "base.html" %}

{% block page_content %}
<div class="page-header">
    <h1>数据仪表盘</h1>
</div>

<!-- 任务状态卡片 -->
<div class="card mb-4">
    <div class="card-header bg-primary text-white">
        <h4 class="card-title">任务状态</h4>
    </div>
    <div class="card-body">
        <div class="row">
            <div class="col-md-4">
                <div class="alert {% if update_running %}alert-success{% else %}alert-warning{% endif %}">
                    <h5>当前状态: <strong>{{ '运行中' if update_running else '已停止' }}</strong></h5>
                </div>
            </div>
            <div class="col-md-4">
                <p><strong>最后更新时间:</strong> {{ last_update_time.strftime('%Y-%m-%d %H:%M:%S') if last_update_time else '从未更新' }}</p>
            </div>
            <div class="col-md-4">
                <p><strong>更新状态:</strong> {{ update_status }}</p>
            </div>
        </div>
        
        <div class="mt-3">
            <a href="{{ url_for('run_now') }}" class="btn btn-primary">立即更新</a>
            {% if update_running %}
            <a href="{{ url_for('stop_task') }}" class="btn btn-danger">停止任务</a>
            {% else %}
            <a href="{{ url_for('task_config') }}" class="btn btn-secondary">配置任务</a>
            {% endif %}
        </div>
    </div>
</div>

<!-- 数据分析卡片 -->
<div class="row">
    <div class="col-md-6">
        <div class="card mb-4">
            <div class="card-header bg-success text-white">
                <h4 class="card-title">内容类型分布</h4>
            </div>
            <div class="card-body">
                {% if analysis %}
                <canvas id="contentTypeChart" width="400" height="300"></canvas>
                <script>
                    var ctx = document.getElementById('contentTypeChart').getContext('2d');
                    var chart = new Chart(ctx, {
                        type: 'pie',
                        data: {
                            labels: {{ analysis.type_counts.keys()|list|tojson }},
                            datasets: [{
                                data: {{ analysis.type_counts.values()|list|tojson }},
                                backgroundColor: [
                                    'rgba(255, 99, 132, 0.6)',
                                    'rgba(54, 162, 235, 0.6)',
                                    'rgba(255, 206, 86, 0.6)',
                                    'rgba(75, 192, 192, 0.6)',
                                    'rgba(153, 102, 255, 0.6)',
                                    'rgba(255, 159, 64, 0.6)'
                                ],
                                borderColor: [
                                    'rgba(255, 99, 132, 1)',
                                    'rgba(54, 162, 235, 1)',
                                    'rgba(255, 206, 86, 1)',
                                    'rgba(75, 192, 192, 1)',
                                    'rgba(153, 102, 255, 1)',
                                    'rgba(255, 159, 64, 1)'
                                ],
                                borderWidth: 1
                            }]
                        },
                        options: {
                            responsive: true,
                            plugins: {
                                legend: {
                                    position: 'bottom'
                                }
                            }
                        }
                    });
                </script>
                {% else %}
                <p class="text-center text-muted">暂无数据</p>
                {% endif %}
            </div>
        </div>
    </div>
    
    <div class="col-md-6">
        <div class="card mb-4">
            <div class="card-header bg-info text-white">
                <h4 class="card-title">每小时活动统计</h4>
            </div>
            <div class="card-body">
                {% if analysis %}
                <canvas id="hourlyChart" width="400" height="300"></canvas>
                <script>
                    var ctx2 = document.getElementById('hourlyChart').getContext('2d');
                    var hourLabels = [];
                    var hourData = [];
                    
                    // 填充24小时数据
                    for (var i = 0; i < 24; i++) {
                        hourLabels.push(i + '点');
                        hourData.push({{ analysis.hourly_activity|default({}) }}[i] || 0);
                    }
                    
                    var chart2 = new Chart(ctx2, {
                        type: 'bar',
                        data: {
                            labels: hourLabels,
                            datasets: [{
                                label: '消息数量',
                                data: hourData,
                                backgroundColor: 'rgba(54, 162, 235, 0.6)',
                                borderColor: 'rgba(54, 162, 235, 1)',
                                borderWidth: 1
                            }]
                        },
                        options: {
                            responsive: true,
                            scales: {
                                y: {
                                    beginAtZero: true,
                                    ticks: {
                                        stepSize: 1
                                    }
                                }
                            }
                        }
                    });
                </script>
                {% else %}
                <p class="text-center text-muted">暂无数据</p>
                {% endif %}
            </div>
        </div>
    </div>
</div>

<!-- 来源统计卡片 -->
<div class="card mb-4">
    <div class="card-header bg-warning text-dark">
        <h4 class="card-title">来源统计</h4>
    </div>
    <div class="card-body">
        {% if analysis %}
        <div class="row">
            {% for source, count in analysis.source_counts.items() %}
            <div class="col-md-3 mb-3">
                <div class="card border-secondary">
                    <div class="card-body text-center">
                        <h5 class="card-title">{{ source }}</h5>
                        <p class="card-text display-4">{{ count }}</p>
                    </div>
                </div>
            </div>
            {% endfor %}
        </div>
        {% else %}
        <p class="text-center text-muted">暂无数据</p>
        {% endif %}
    </div>
</div>

<!-- 最新记录 -->
<div class="card">
    <div class="card-header bg-secondary text-white">
        <h4 class="card-title">最新记录</h4>
    </div>
    <div class="card-body">
        {% if latest_records %}
        <div class="table-responsive">
            <table class="table table-striped">
                <thead>
                    <tr>
                        <th>内容</th>
                        <th>来源</th>
                        <th>时间</th>
                    </tr>
                </thead>
                <tbody>
                    {% for record in latest_records %}
                    <tr>
                        <td>{{ record.content }}</td>
                        <td>{{ record.from_source }}</td>
                        <td>{{ datetime.fromtimestamp(record.createTime).strftime('%Y-%m-%d %H:%M:%S') }}</td>
                    </tr>
                    {% endfor %}
                </tbody>
            </table>
        </div>
        {% else %}
        <p class="text-center text-muted">暂无数据</p>
        {% endif %}
        <div class="mt-3">
            <a href="{{ url_for('query') }}" class="btn btn-info">查看更多</a>
        </div>
    </div>
</div>
{% endblock %}

{% block scripts %}
{{ super() }}
<script>
// 实时更新任务状态
function updateTaskStatus() {
    $.get('/api/task/status', function(data) {
        if (data.running) {
            $('.alert').removeClass('alert-warning').addClass('alert-success');
            $('.alert h5 strong').text('运行中');
        } else {
            $('.alert').removeClass('alert-success').addClass('alert-warning');
            $('.alert h5 strong').text('已停止');
        }
        
        if (data.last_update_time) {
            var lastUpdate = new Date(data.last_update_time);
            $('p:contains("最后更新时间") strong').text(lastUpdate.toLocaleString());
        }
        
        $('p:contains("更新状态") strong').text(data.status);
    });
}

// 每10秒更新一次任务状态
setInterval(updateTaskStatus, 10000);
</script>
{% endblock %}
'''
    
    # 创建任务配置模板
    task_config_template = '''{% extends "base.html" %}

{% block page_content %}
<div class="page-header">
    <h1>任务配置</h1>
</div>

<div class="card">
    <div class="card-header bg-primary text-white">
        <h4 class="card-title">定时更新设置</h4>
    </div>
    <div class="card-body">
        <form method="POST">
            {{ form.hidden_tag() }}
            
            <div class="form-group">
                {{ form.start_time.label(class="form-control-label") }}
                {{ form.start_time(class="form-control", placeholder="YYYY-MM-DD HH:MM:SS") }}
                {% for error in form.start_time.errors %}
                <div class="alert alert-danger mt-2">{{ error }}</div>
                {% endfor %}
            </div>
            
            <div class="form-group">
                {{ form.interval_minutes.label(class="form-control-label") }}
                {{ form.interval_minutes(class="form-control") }}
                {% for error in form.interval_minutes.errors %}
                <div class="alert alert-danger mt-2">{{ error }}</div>
                {% endfor %}
            </div>
            
            <div class="form-group">
                {{ form.target_content.label(class="form-control-label") }}
                {{ form.target_content(class="form-control", placeholder="如 [domain.end]") }}
                <small class="form-text text-muted">{{ form.target_content.description }}</small>
                {% for error in form.target_content.errors %}
                <div class="alert alert-danger mt-2">{{ error }}</div>
                {% endfor %}
            </div>
            
            {{ form.submit(class="btn btn-primary btn-lg") }}
        </form>
    </div>
</div>

<div class="card mt-4">
    <div class="card-header bg-secondary text-white">
        <h4 class="card-title">使用说明</h4>
    </div>
    <div class="card-body">
        <ul class="list-group">
            <li class="list-group-item">1. 设置任务开始时间，可以是当前时间或未来某个时间</li>
            <li class="list-group-item">2. 设置更新频率，单位为分钟</li>
            <li class="list-group-item">3. 可选：设置目标内容，当数据中包含此内容时，任务将自动停止</li>
            <li class="list-group-item">4. 点击"开始任务"按钮启动定时更新</li>
            <li class="list-group-item">5. 在仪表盘页面可以查看任务状态和停止任务</li>
        </ul>
    </div>
</div>
{% endblock %}
'''
    
    # 创建查询模板
    query_template = '''{% extends "base.html" %}

{% block page_content %}
<div class="page-header">
    <h1>数据查询</h1>
</div>

<div class="row">
    <div class="col-md-4">
        <div class="card">
            <div class="card-header bg-primary text-white">
                <h4 class="card-title">查询条件</h4>
            </div>
            <div class="card-body">
                <form method="POST">
                    {{ form.hidden_tag() }}
                    
                    <div class="form-group">
                        {{ form.start_time.label(class="form-control-label") }}
                        {{ form.start_time(class="form-control", placeholder="YYYY-MM-DD HH:MM:SS") }}
                        {% for error in form.start_time.errors %}
                        <div class="alert alert-danger mt-2">{{ error }}</div>
                        {% endfor %}
                    </div>
                    
                    <div class="form-group">
                        {{ form.end_time.label(class="form-control-label") }}
                        {{ form.end_time(class="form-control", placeholder="YYYY-MM-DD HH:MM:SS") }}
                        {% for error in form.end_time.errors %}
                        <div class="alert alert-danger mt-2">{{ error }}</div>
                        {% endfor %}
                    </div>
                    
                    <div class="form-group">
                        {{ form.content_type.label(class="form-control-label") }}
                        {{ form.content_type(class="form-control", placeholder="如 group.start") }}
                        <small class="form-text text-muted">{{ form.content_type.description }}</small>
                        {% for error in form.content_type.errors %}
                        <div class="alert alert-danger mt-2">{{ error }}</div>
                        {% endfor %}
                    </div>
                    
                    <div class="form-group">
                        {{ form.source.label(class="form-control-label") }}
                        {{ form.source(class="form-control", placeholder="如 Better原神") }}
                        <small class="form-text text-muted">{{ form.source.description }}</small>
                        {% for error in form.source.errors %}
                        <div class="alert alert-danger mt-2">{{ error }}</div>
                        {% endfor %}
                    </div>
                    
                    <div class="form-group">
                        {{ form.channel.label(class="form-control-label") }}
                        {{ form.channel(class="form-control", placeholder="如 WX_MP") }}
                        <small class="form-text text-muted">{{ form.channel.description }}</small>
                        {% for error in form.channel.errors %}
                        <div class="alert alert-danger mt-2">{{ error }}</div>
                        {% endfor %}
                    </div>
                    
                    <div class="form-group">
                        {{ form.limit.label(class="form-control-label") }}
                        {{ form.limit(class="form-control") }}
                        {% for error in form.limit.errors %}
                        <div class="alert alert-danger mt-2">{{ error }}</div>
                        {% endfor %}
                    </div>
                    
                    {{ form.submit(class="btn btn-primary btn-lg") }}
                </form>
            </div>
        </div>
    </div>
    
    <div class="col-md-8">
        <div class="card">
            <div class="card-header bg-info text-white">
                <h4 class="card-title">查询结果</h4>
            </div>
            <div class="card-body">
                {% if results %}
                <div class="mb-3">
                    <p><strong>总记录数:</strong> {{ results.total_count }}</p>
                    <p><strong>返回记录数:</strong> {{ results.returned_count }}</p>
                </div>
                
                {% if results.results %}
                <div class="table-responsive">
                    <table class="table table-striped table-hover">
                        <thead>
                            <tr>
                                <th>内容</th>
                                <th>来源</th>
                                <th>渠道</th>
                                <th>时间</th>
                            </tr>
                        </thead>
                        <tbody>
                            {% for record in results.results %}
                            <tr>
                                <td>{{ record.content }}</td>
                                <td>{{ record.from }}</td>
                                <td>{{ record.channel }}</td>
                                <td>{{ datetime.fromtimestamp(record.createTime).strftime('%Y-%m-%d %H:%M:%S') }}</td>
                            </tr>
                            {% endfor %}
                        </tbody>
                    </table>
                </div>
                
                <div class="mt-3">
                    <button class="btn btn-secondary" onclick="exportResults()">导出结果</button>
                </div>
                
                <script>
                function exportResults() {
                    var data = {{ results.results|tojson|safe }};
                    var blob = new Blob([JSON.stringify(data, null, 2)], {type: 'application/json'});
                    var url = URL.createObjectURL(blob);
                    var a = document.createElement('a');
                    a.href = url;
                    a.download = 'query_results_' + new Date().toISOString().slice(0,10) + '.json';
                    document.body.appendChild(a);
                    a.click();
                    document.body.removeChild(a);
                    URL.revokeObjectURL(url);
                }
                </script>
                {% else %}
                <p class="text-center text-muted">没有找到符合条件的记录</p>
                {% endif %}
                {% else %}
                <p class="text-center text-muted">请设置查询条件并点击查询按钮</p>
                {% endif %}
            </div>
        </div>
    </div>
</div>
{% endblock %}
'''
    
    # 创建CSS文件
    css_content = '''body {
    padding-top: 60px;
    background-color: #f5f5f5;
}

.card {
    border-radius: 8px;
    box-shadow: 0 2px 10px rgba(0,0,0,0.1);
}

.card-header {
    border-top-left-radius: 8px;
    border-top-right-radius: 8px;
}

.jumbotron {
    background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
    color: white;
    border-radius: 10px;
    box-shadow: 0 5px 15px rgba(0,0,0,0.2);
}

.btn-primary {
    background-color: #667eea;
    border-color: #667eea;
}

.btn-primary:hover {
    background-color: #5a67d8;
    border-color: #5a67d8;
}

.navbar {
    background-color: #2c3e50;
    border-radius: 0;
}

.navbar-brand {
    color: white !important;
    font-size: 1.5rem;
}

.nav > li > a {
    color: white !important;
}

.nav > li > a:hover {
    background-color: #34495e !important;
}

.form-control:focus {
    border-color: #667eea;
    box-shadow: 0 0 0 0.2rem rgba(102, 126, 234, 0.25);
}

.alert {
    border-radius: 6px;
}

.table-hover tbody tr:hover {
    background-color: rgba(102, 126, 234, 0.1);
}

/* 响应式调整 */
@media (max-width: 768px) {
    .navbar-collapse {
        background-color: #2c3e50;
    }
    
    .card {
        margin-bottom: 20px;
    }
}
'''
    
    # 写入模板文件
    with open(os.path.join(templates_dir, 'base.html'), 'w', encoding='utf-8') as f:
        f.write(base_template)
    
    with open(os.path.join(templates_dir, 'index.html'), 'w', encoding='utf-8') as f:
        f.write(index_template)
    
    with open(os.path.join(templates_dir, 'dashboard.html'), 'w', encoding='utf-8') as f:
        f.write(dashboard_template)
    
    with open(os.path.join(templates_dir, 'task_config.html'), 'w', encoding='utf-8') as f:
        f.write(task_config_template)
    
    with open(os.path.join(templates_dir, 'query.html'), 'w', encoding='utf-8') as f:
        f.write(query_template)
    
    # 写入CSS文件
    with open(os.path.join(static_dir, 'style.css'), 'w', encoding='utf-8') as f:
        f.write(css_content)

# 应用启动
if __name__ == '__main__':
    # 创建模板文件
    create_templates()
    
    # 启动应用
    logger.info("XXTUI数据收集器Web应用启动")
    app.run(host='0.0.0.0', port=5000, debug=True)