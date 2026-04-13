"""
Flink WordCount实现
使用Apache Flink的Table API进行批处理WordCount

运行方式：
1. 本地模式（单机）:
   python wordcount_flink.py --input ../data/test_1M.txt --output results/flink_result.txt

2. 集群模式（需要Flink集群）:
   flink run -py wordcount_flink.py --input hdfs://namenode:9000/input/test_1M.txt --output hdfs://namenode:9000/output/wordcount
"""

import argparse
import sys
import os
import time

# 设置编码环境变量，解决 Windows GBK 编码问题
if sys.platform == 'win32':
    os.environ['PYTHONIOENCODING'] = 'utf-8'
    # 设置环境变量让 PyFlink 使用 UTF-8 编码
    os.environ['PYFLINK_CLIENT_ENCODING'] = 'utf-8'

try:
    from pyflink.table import TableEnvironment, EnvironmentSettings, DataTypes  # type: ignore
    from pyflink.table.expressions import col, lit  # type: ignore
    from pyflink.table.udf import udf, udtf  # type: ignore
    from pyflink.common.typeinfo import Types  # type: ignore
    HAS_FLINK = True
except ImportError:
    HAS_FLINK = False
    print("警告: PyFlink未安装。请运行: pip install apache-flink")


def format_path(path):
    """
    格式化文件路径，确保 Flink 能正确识别
    对于 Windows，添加 file:/// 前缀并转换路径分隔符
    """
    abs_path = os.path.abspath(path)
    if sys.platform == 'win32':
        return "file:///" + abs_path.replace("\\", "/")
    return "file://" + abs_path


def split_words(line):
    """将文本行分割成单词"""
    if not line:
        return []
    words = line.strip().lower().split()
    return [w for w in words if w]


def wordcount_flink(input_path, output_path, parallelism=None, disable_chaining=False):
    """
    使用Flink Table API实现WordCount
    
    Args:
        input_path: 输入文件路径（本地文件或HDFS路径）
        output_path: 输出文件路径（本地文件或HDFS路径）
        parallelism: 并行度（可选，默认使用Flink默认值）
        disable_chaining: 是否禁用算子链（用于调试，确保任务真正并行）
    """
    if not HAS_FLINK:
        raise RuntimeError("PyFlink未安装。请运行: pip install apache-flink")
    
    # 格式化文件路径（Windows 兼容性）
    input_path = format_path(input_path)
    output_path = format_path(output_path)
    
    print(f"开始执行Flink WordCount作业...")
    print(f"输入路径: {input_path}")
    print(f"输出路径: {output_path}")
    if parallelism:
        print(f"并行度: {parallelism}")
    
    # 创建批处理环境
    env_settings = EnvironmentSettings.new_instance().in_batch_mode().build()
    t_env = TableEnvironment.create(environment_settings=env_settings)
    
    # 配置优化参数
    config = t_env.get_config().get_configuration()
    
    # 设置并行度
    if parallelism:
        config.set_string("parallelism.default", str(parallelism))
    
    # 性能优化配置（可选，用于调试和优化）
    # 禁用算子链（用于调试，确保任务真正并行）
    if disable_chaining:
        config.set_string("pipeline.operator-chaining.enabled", "false")
        print("算子链已禁用（用于调试并行度）", file=sys.stderr)
    
    # 注册表函数（UDTF）：分割单词
    # UDTF 接收一行，yield 多行（用于 flat_map）
    # 注意：参数名必须是 result_types（复数），值必须是列表
    @udtf(result_types=[DataTypes.STRING()])
    def split_words_udtf(line):
        if line:
            words = line.strip().lower().split()
            for word in words:
                if word:  # 过滤空字符串
                    yield word
    
    t_env.create_temporary_function("split_words", split_words_udtf)
    
    # 读取输入文件
    # 注意：这里使用简化的方式，实际使用时可能需要根据Flink版本调整
    t_env.execute_sql(f"""
        CREATE TABLE input_table (
            line STRING
        ) WITH (
            'connector' = 'filesystem',
            'path' = '{input_path}',
            'format' = 'raw',
            'raw.charset' = 'UTF-8'
        )
    """)
    
    # 执行WordCount
    # 注意：flat_map 的别名应该在 flat_map 之后，select 之前
    result_table = t_env.from_path('input_table') \
        .flat_map(split_words_udtf(col('line'))) \
        .alias('word') \
        .group_by(col('word')) \
        .select(col('word'), col('word').count.alias('count'))
    
    # 写入输出
    # 注意：count 是 SQL 保留关键字，需要使用反引号转义
    t_env.execute_sql(f"""
        CREATE TABLE output_table (
            word STRING,
            `count` BIGINT
        ) WITH (
            'connector' = 'filesystem',
            'path' = '{output_path}',
            'format' = 'csv',
            'csv.field-delimiter' = '\t'
        )
    """)
    
    # 提交作业并等待完成
    # 注意：在批处理模式下，execute_insert() 调用时会进行查询优化和计划编译
    # 但作业的实际执行是在 wait() 期间进行的
    
    # 阶段1：准备阶段（查询优化和计划编译，不计时）
    print("Flink 环境已就绪，开始查询优化和计划编译...", file=sys.stderr)
    prep_start = time.perf_counter()
    
    handle = result_table.execute_insert('output_table')
    
    prep_end = time.perf_counter()
    prep_time = prep_end - prep_start
    
    print(f"查询优化和计划编译完成，耗时: {prep_time:.3f} 秒", file=sys.stderr)
    print("作业已提交，开始执行...", file=sys.stderr)
    
    # 阶段2：执行阶段（作业实际执行时间，精确计时）
    # 使用 time.perf_counter() 获得最高精度的计时（纳秒级精度）
    start_execution = time.perf_counter()
    
    handle.wait()  # 等待作业完成（这是作业实际执行的时间）
    
    end_execution = time.perf_counter()
    pure_execution_time = end_execution - start_execution
    
    # 输出纯执行时间到 stderr（使用特殊格式，方便 benchmark 脚本解析）
    # 这个时间是从 wait() 开始到结束的时间，即作业实际执行时间
    print(f"[PURE_EXECUTION_TIME] {pure_execution_time:.6f}", file=sys.stderr)
    print(f"作业执行完成！", file=sys.stderr)
    print(f"  - 准备时间（优化+编译）: {prep_time:.3f} 秒", file=sys.stderr)
    print(f"  - 纯执行时间: {pure_execution_time:.3f} 秒", file=sys.stderr)
    
    print(f"WordCount作业执行完成！结果已保存至: {output_path}")
    print(f"纯作业执行耗时: {pure_execution_time:.2f} 秒")


def wordcount_flink_simple(input_path, output_path, parallelism=None):
    """
    使用Flink Table API的简化版本（更接近MapReduce风格）
    这个版本使用更简单的SQL-like语法
    
    Args:
        input_path: 输入文件路径
        output_path: 输出文件路径
        parallelism: 并行度
    """
    if not HAS_FLINK:
        raise RuntimeError("PyFlink未安装。请运行: pip install apache-flink")
    
    from pyflink.table import TableEnvironment, EnvironmentSettings  # type: ignore
    from pyflink.table.expressions import col, lit  # type: ignore
    from pyflink.table.udf import udf  # type: ignore
    from pyflink.common.typeinfo import Types  # type: ignore
    
    # 创建批处理环境
    env_settings = EnvironmentSettings.new_instance().in_batch_mode().build()
    t_env = TableEnvironment.create(environment_settings=env_settings)
    
    if parallelism:
        t_env.get_config().get_configuration().set_string("parallelism.default", str(parallelism))
    
    # 这个函数直接调用 wordcount_flink，保持 API 兼容性
    print(f"开始执行Flink WordCount作业（简化版）...")
    print(f"输入路径: {input_path}")
    print(f"输出路径: {output_path}")
    if parallelism:
        print(f"并行度: {parallelism}")
    
    # 调用主实现（使用默认的算子链设置）
    wordcount_flink(input_path, output_path, parallelism, disable_chaining=False)


def main():
    parser = argparse.ArgumentParser(description='Flink WordCount实现')
    parser.add_argument('--input', '-i', required=True,
                        help='输入文件路径（本地文件或HDFS路径）')
    parser.add_argument('--output', '-o', required=True,
                        help='输出文件路径（本地文件或HDFS路径）')
    parser.add_argument('--parallelism', '-p', type=int, default=None,
                        help='并行度（可选，默认使用Flink默认值）')
    parser.add_argument('--api', choices=['table', 'dataset'], default='table',
                        help='使用的API类型：table（Table API）或dataset（DataSet API）')
    parser.add_argument('--disable-chaining', action='store_true',
                        help='禁用算子链（用于调试，确保任务真正并行）')
    
    args = parser.parse_args()
    
    try:
        if args.api == 'table':
            wordcount_flink(args.input, args.output, args.parallelism, args.disable_chaining)
        else:
            wordcount_flink_simple(args.input, args.output, args.parallelism)
        print("WordCount作业执行完成！")
    except Exception as e:
        print(f"错误: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == '__main__':
    main()

