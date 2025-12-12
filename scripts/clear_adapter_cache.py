# -*- coding: utf-8 -*-
"""
清除适配器缓存脚本
Clear adapter cache script

用于清除所有适配器的缓存数据,解决缓存数据错误的问题
"""

import sys
import os

# 添加项目根目录到 Python 路径
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, project_root)

from app.services.exchanges.adapters.cache_manager import adapter_cache_manager
from app.core.logging import get_logger

logger = get_logger(__name__)


def clear_all_adapter_cache():
    """清除所有适配器缓存"""
    try:
        logger.info("🧹 开始清除所有适配器缓存...")
        
        # 获取清除前的统计信息
        stats_before = adapter_cache_manager.get_stats()
        logger.info(f"📊 清除前缓存统计: {stats_before['current_state']['total_entries']} 个条目")
        
        # 清除所有缓存
        adapter_cache_manager.clear()
        
        # 获取清除后的统计信息
        stats_after = adapter_cache_manager.get_stats()
        logger.info(f"📊 清除后缓存统计: {stats_after['current_state']['total_entries']} 个条目")
        
        logger.info("✅ 适配器缓存清除完成")
        return True
        
    except Exception as e:
        logger.error(f"❌ 清除适配器缓存失败: {e}")
        return False


def clear_position_cache_only():
    """仅清除持仓相关的缓存"""
    try:
        logger.info("🧹 开始清除持仓相关缓存...")
        
        # 清除持仓缓存
        adapter_cache_manager.invalidate(pattern="position", data_type="position")
        adapter_cache_manager.invalidate(pattern="binance_position")
        
        logger.info("✅ 持仓缓存清除完成")
        return True
        
    except Exception as e:
        logger.error(f"❌ 清除持仓缓存失败: {e}")
        return False


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="清除适配器缓存")
    parser.add_argument(
        "--type",
        choices=["all", "position"],
        default="all",
        help="缓存类型: all=所有缓存, position=仅持仓缓存"
    )
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("适配器缓存清除工具")
    print("=" * 60)
    
    if args.type == "all":
        success = clear_all_adapter_cache()
    else:
        success = clear_position_cache_only()
    
    if success:
        print("\n✅ 缓存清除成功! 请重启服务以使更改生效.")
        sys.exit(0)
    else:
        print("\n❌ 缓存清除失败! 请查看日志了解详情.")
        sys.exit(1)

