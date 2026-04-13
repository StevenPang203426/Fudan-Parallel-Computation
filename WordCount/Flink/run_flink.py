"""
Flink WordCount运行脚本
支持本地模式和集群模式
"""

import os
import sys
import argparse
import subprocess
import time
from pathlib import Path

# 设置编码环境变量，解决 Windows GBK 编码问题
if sys.platform == 'win32':
    os.environ['PYTHONIOENCODING'] = 'utf-8'
    os.environ['PYFLINK_CLIENT_ENCODING'] = 'utf-8'


def read_flink_output(output_path):
    """
    读取 Flink 输出文件或目录
    Flink 可能将输出写入目录（包含 part 文件），也可能写入单个文件
    
    Args:
        output_path: 输出路径（可以是字符串或 Path 对象，支持相对路径和绝对路径）
    
    Returns:
        list: 所有行的列表
    """
    output_path = Path(output_path)
    
    # 如果是相对路径，转换为绝对路径
    if not output_path.is_absolute():
        # 假设相对于脚本所在目录
        output_path = Path(__file__).parent / output_path
    
    lines = []
    
    if output_path.is_dir():
        # Flink 输出到目录，读取所有 part 文件
        part_files = sorted(output_path.glob('part-*'))
        if not part_files:
            # 如果没有 part-* 文件，尝试读取所有文件（排除目录）
            part_files = sorted([f for f in output_path.iterdir() if f.is_file()])
        
        for part_file in part_files:
            try:
                with open(part_file, 'r', encoding='utf-8') as f:
                    lines.extend(f.readlines())
            except Exception as e:
                print(f"警告: 无法读取文件 {part_file}: {e}", file=sys.stderr)
    elif output_path.is_file():
        # 单个文件
        try:
            with open(output_path, 'r', encoding='utf-8') as f:
                lines = f.readlines()
        except Exception as e:
            print(f"警告: 无法读取文件 {output_path}: {e}", file=sys.stderr)
    
    return lines


def check_flink_environment():
    """检查Flink环境是否可用"""
    try:
        result = subprocess.run(
            ['flink', '--version'],
            capture_output=True,
            text=True,
            encoding='utf-8',
            errors='replace',
            timeout=10
        )
        if result.returncode == 0:
            print("[OK] Flink环境检查通过")
            print(result.stdout)
            return True
    except FileNotFoundError:
        pass
    except Exception as e:
        print(f"检查Flink环境时出错: {e}")
    
    print("[FAIL] Flink未找到或未正确配置")
    print("提示: 请确保Flink已安装并在PATH中，或设置FLINK_HOME环境变量")
    return False


def run_flink_local(input_file, output_file, parallelism=None):
    """
    在本地模式下运行Flink WordCount
    使用PyFlink（Python API）
    """
    script_path = Path(__file__).parent / 'wordcount_flink.py'
    
    if not script_path.exists():
        print(f"错误: 找不到脚本文件 {script_path}")
        return False
    
    cmd = [sys.executable, str(script_path), 
           '--input', str(input_file),
           '--output', str(output_file)]
    
    if parallelism:
        cmd.extend(['--parallelism', str(parallelism)])
    
    print(f"执行命令: {' '.join(cmd)}")
    print(f"输入文件: {input_file}")
    print(f"输出文件: {output_file}")
    print("-" * 60)
    
    start_time = time.time()
    
    try:
        result = subprocess.run(
            cmd, 
            check=True, 
            text=True,
            encoding='utf-8',
            errors='replace'
        )
        elapsed_time = time.time() - start_time
        
        print("-" * 60)
        print(f"[OK] WordCount执行成功！")
        print(f"耗时: {elapsed_time:.2f} 秒")
        
        # 显示结果摘要
        output_path = Path(output_file)
        if output_path.exists():
            lines = read_flink_output(output_path)
            if lines:
                print(f"结果行数: {len(lines)}")
                print("\n前10个结果:")
                for i, line in enumerate(lines[:10], 1):
                    print(f"  {i}. {line.strip()}")
            else:
                print("警告: 输出文件为空")
        
        return True
    except subprocess.CalledProcessError as e:
        print(f"[FAIL] 执行失败，返回码: {e.returncode}")
        return False
    except Exception as e:
        print(f"[FAIL] 执行出错: {e}")
        return False


def run_flink_cluster(input_path, output_path, parallelism=None, 
                     jobmanager=None, jar_path=None):
    """
    在集群模式下运行Flink WordCount
    """
    if jar_path:
        # 使用Java JAR文件
        script_path = Path(__file__).parent / 'wordcount_flink_java.py'
        cmd = [sys.executable, str(script_path),
               '--input', input_path,
               '--output', output_path,
               '--jar', jar_path]
        
        if parallelism:
            cmd.extend(['--parallelism', str(parallelism)])
        if jobmanager:
            cmd.extend(['--jobmanager', jobmanager])
    else:
        # 使用PyFlink（需要Flink集群支持Python）
        script_path = Path(__file__).parent / 'wordcount_flink.py'
        cmd = ['flink', 'run', '-py', str(script_path),
               '--input', input_path,
               '--output', output_path]
        
        if parallelism:
            cmd.extend(['-p', str(parallelism)])
        if jobmanager:
            cmd.extend(['-m', jobmanager])
    
    print(f"执行命令: {' '.join(cmd)}")
    print(f"输入路径: {input_path}")
    print(f"输出路径: {output_path}")
    print("-" * 60)
    
    start_time = time.time()
    
    try:
        result = subprocess.run(
            cmd, 
            check=True, 
            text=True,
            encoding='utf-8',
            errors='replace'
        )
        elapsed_time = time.time() - start_time
        
        print("-" * 60)
        print(f"[OK] WordCount作业提交成功！")
        print(f"耗时: {elapsed_time:.2f} 秒")
        print("提示: 可以在Flink Web UI中查看作业状态")
        return True
    except subprocess.CalledProcessError as e:
        print(f"[FAIL] 作业提交失败，返回码: {e.returncode}")
        return False
    except Exception as e:
        print(f"[FAIL] 执行出错: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(
        description='运行Flink WordCount作业',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  # 本地模式
  python run_flink.py --input ../data/test_1M.txt --output results/flink_result.txt --local
  
  # 集群模式（HDFS）
  python run_flink.py --input hdfs://namenode:9000/input/test_1M.txt \\
                      --output hdfs://namenode:9000/output/wordcount \\
                      --cluster --jobmanager localhost:8081
        """
    )
    
    parser.add_argument('--input', '-i', required=True,
                        help='输入文件路径')
    parser.add_argument('--output', '-o', required=True,
                        help='输出文件路径')
    parser.add_argument('--local', action='store_true',
                        help='本地模式（默认）')
    parser.add_argument('--cluster', action='store_true',
                        help='集群模式')
    parser.add_argument('--parallelism', '-p', type=int, default=None,
                        help='并行度')
    parser.add_argument('--jobmanager', '-m', type=str, default=None,
                        help='JobManager地址（集群模式，格式：host:port）')
    parser.add_argument('--jar', '-j', type=str, default=None,
                        help='Flink作业JAR文件路径（集群模式，使用Java API时）')
    parser.add_argument('--check-env', action='store_true',
                        help='检查Flink环境')
    
    args = parser.parse_args()
    
    # 检查环境
    if args.check_env:
        check_flink_environment()
        return
    
    # 确定运行模式
    if args.cluster:
        mode = 'cluster'
    else:
        mode = 'local'
    
    print("=" * 60)
    print("Flink WordCount")
    print("=" * 60)
    print(f"运行模式: {mode}")
    print()
    
    # 执行
    if mode == 'local':
        success = run_flink_local(args.input, args.output, args.parallelism)
    else:
        success = run_flink_cluster(
            args.input, args.output, args.parallelism,
            args.jobmanager, args.jar
        )
    
    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()

