"""
Flink WordCount实现 - 使用Java API包装器
这是一个更接近原生Flink的Python包装实现

注意：这个版本需要Flink Java API，通常用于生产环境
"""

import subprocess
import os
import sys
import argparse
import tempfile


def create_flink_java_wordcount(jar_path=None):
    """
    创建Flink Java WordCount作业的JAR文件
    
    如果jar_path已存在，直接使用；否则需要先编译Java代码
    """
    if jar_path and os.path.exists(jar_path):
        return jar_path
    
    # 这里应该编译Java代码生成JAR
    # 为了简化，我们假设用户已经准备好了JAR文件
    print("警告: 需要Flink WordCount的JAR文件")
    print("请先编译Java代码或使用预编译的JAR文件")
    return None


def run_flink_wordcount(input_path, output_path, jar_path, parallelism=None, 
                       flink_home=None, jobmanager=None):
    """
    运行Flink WordCount作业
    
    Args:
        input_path: 输入路径（HDFS或本地）
        output_path: 输出路径（HDFS或本地）
        jar_path: Flink作业JAR文件路径
        parallelism: 并行度
        flink_home: Flink安装目录
        jobmanager: JobManager地址（格式：host:port）
    """
    # 查找flink命令
    if flink_home:
        flink_cmd = os.path.join(flink_home, 'bin', 'flink')
    else:
        flink_cmd = 'flink'
    
    # 构建命令
    cmd = [flink_cmd, 'run']
    
    if jobmanager:
        cmd.extend(['-m', jobmanager])
    
    if parallelism:
        cmd.extend(['-p', str(parallelism)])
    
    cmd.append(jar_path)
    cmd.extend(['--input', input_path])
    cmd.extend(['--output', output_path])
    
    print(f"执行命令: {' '.join(cmd)}")
    
    try:
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
        print(result.stdout)
        if result.stderr:
            print("警告:", result.stderr, file=sys.stderr)
        return True
    except subprocess.CalledProcessError as e:
        print(f"错误: Flink作业执行失败", file=sys.stderr)
        print(f"返回码: {e.returncode}", file=sys.stderr)
        print(f"错误输出: {e.stderr}", file=sys.stderr)
        return False
    except FileNotFoundError:
        print(f"错误: 找不到flink命令。请确保Flink已安装并在PATH中，或设置flink_home参数", file=sys.stderr)
        return False


def main():
    parser = argparse.ArgumentParser(description='Flink WordCount (Java API)')
    parser.add_argument('--input', '-i', required=True,
                        help='输入文件路径')
    parser.add_argument('--output', '-o', required=True,
                        help='输出文件路径')
    parser.add_argument('--jar', '-j', required=True,
                        help='Flink作业JAR文件路径')
    parser.add_argument('--parallelism', '-p', type=int, default=None,
                        help='并行度')
    parser.add_argument('--flink-home', type=str, default=None,
                        help='Flink安装目录')
    parser.add_argument('--jobmanager', '-m', type=str, default=None,
                        help='JobManager地址（格式：host:port）')
    
    args = parser.parse_args()
    
    if not os.path.exists(args.jar):
        print(f"错误: JAR文件不存在: {args.jar}", file=sys.stderr)
        sys.exit(1)
    
    success = run_flink_wordcount(
        args.input, args.output, args.jar,
        args.parallelism, args.flink_home, args.jobmanager
    )
    
    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()

