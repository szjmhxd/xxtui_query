#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
XXTUI数据收集器Web应用启动脚本
"""

import os
import subprocess
import sys
import time

# 检查Python版本
if sys.version_info < (3, 6):
    print("错误: 需要Python 3.6或更高版本")
    sys.exit(1)

# 必要的依赖包列表
required_packages = [
    'flask',
    'flask-sqlalchemy',
    'flask-bootstrap',
    'apscheduler',
    'requests',
    'pandas',
    'python-dateutil',
    'flask-wtf',
    'wtforms'
]

# 安装依赖
def install_dependencies():
    """
    安装所需的依赖包
    """
    print("正在安装依赖包...")
    success = True
    
    try:
        # 升级pip
        print("正在升级pip...")
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '--upgrade', 'pip'])
    except Exception as e:
        print(f"升级pip时出错: {str(e)}")
        print("继续安装其他依赖...")
    
    # 逐个安装依赖包，增加成功率
    for package in required_packages:
        print(f"正在安装 {package}...")
        try:
            subprocess.check_call([sys.executable, '-m', 'pip', 'install', package])
            print(f"✓ {package} 安装成功")
        except Exception as e:
            print(f"✗ 安装 {package} 时出错: {str(e)}")
            print(f"尝试使用 --user 选项重新安装 {package}...")
            try:
                subprocess.check_call([sys.executable, '-m', 'pip', 'install', '--user', package])
                print(f"✓ {package} 安装成功 (--user 模式)")
            except Exception as e2:
                print(f"✗ 再次尝试安装 {package} 失败: {str(e2)}")
                success = False
        time.sleep(1)  # 短暂延迟，避免请求过快
    
    if success:
        print("\n✓ 所有依赖包安装成功！")
    else:
        print("\n⚠️  部分依赖包安装失败，请检查网络连接或权限问题")
    
    return success

# 检查依赖是否已安装
def check_dependencies():
    """
    检查关键依赖是否已安装
    """
    # 包名到导入名的映射，处理特殊情况
    package_import_mapping = {
        'flask': 'flask',
        'flask-sqlalchemy': 'flask_sqlalchemy',
        'flask-bootstrap': 'flask_bootstrap',
        'apscheduler': 'apscheduler',
        'requests': 'requests',
        'pandas': 'pandas',
        'python-dateutil': 'dateutil',  # 这个是特殊情况
        'flask-wtf': 'flask_wtf',
        'wtforms': 'wtforms'
    }
    
    missing_packages = []
    for package in required_packages:
        import_name = package_import_mapping.get(package, package.replace('-', '_'))
        try:
            # 尝试导入包
            __import__(import_name)
            print(f"✓ 已检测到 {package} ({import_name})")
        except ImportError:
            print(f"✗ 未检测到 {package} ({import_name})")
            missing_packages.append(package)
    
    if missing_packages:
        print(f"缺少以下依赖包: {', '.join(missing_packages)}")
        return False
    print("所有依赖包检测通过")
    return True

# 启动应用
def start_app():
    """
    启动Flask应用
    """
    print("正在启动XXTUI数据收集器Web应用...")
    print("应用将在浏览器中运行在: http://localhost:5000")
    print("按 Ctrl+C 停止应用")
    print("="*60)
    
    try:
        # 直接运行app.py
        subprocess.run([sys.executable, 'app.py'])
    except KeyboardInterrupt:
        print("\n应用已停止")
    except Exception as e:
        print(f"启动应用时出错: {str(e)}")

# 主函数
def main():
    print("XXTUI数据收集器Web应用启动脚本")
    print("="*60)
    
    # 首先检查是否已安装依赖
    if not check_dependencies():
        # 如果缺少依赖，尝试安装
        install_dependencies()
    else:
        print("所有依赖包已安装")
    
    # 再次检查依赖
    if not check_dependencies():
        print("\n错误: 关键依赖包未安装成功")
        print("请尝试手动安装以下命令:")
        print(f"pip install {' '.join(required_packages)}")
        sys.exit(1)
    
    # 启动应用
    start_app()

if __name__ == '__main__':
    main()