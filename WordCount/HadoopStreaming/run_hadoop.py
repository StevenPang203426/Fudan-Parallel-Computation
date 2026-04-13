#!/usr/bin/env python3
"""
运行Hadoop Streaming WordCount作业的脚本
"""
import os
import sys
import subprocess
import argparse


def check_hadoop():
    """检查Hadoop是否安装并可用"""
    try:
        result = subprocess.run(['hadoop', 'version'], 
                              capture_output=True, 
                              text=True, 
                              timeout=10)
        if result.returncode == 0:
            print("Hadoop已安装:")
            print(result.stdout.split('\n')[0])
            return True
        else:
            print("错误: Hadoop命令执行失败")
            return False
    except FileNotFoundError:
        print("错误: 未找到Hadoop命令")
        print("请确保Hadoop已安装并添加到PATH环境变量中")
        return False
    except Exception as e:
        print(f"错误: 检查Hadoop时出错 - {e}")
        return False


def run_wordcount(input_path, output_path, mapper='mapper.py', reducer='reducer.py'):
    """
    运行Hadoop Streaming WordCount作业
    
    Args:
        input_path: HDFS输入路径
        output_path: HDFS输出路径
        mapper: Mapper脚本路径
        reducer: Reducer脚本路径
    """
    # 获取当前脚本所在目录
    script_dir = os.path.dirname(os.path.abspath(__file__))
    mapper_path = os.path.join(script_dir, mapper)
    reducer_path = os.path.join(script_dir, reducer)
    
    # 检查mapper和reducer文件是否存在
    if not os.path.exists(mapper_path):
        print(f"错误: Mapper文件不存在: {mapper_path}")
        return False
    
    if not os.path.exists(reducer_path):
        print(f"错误: Reducer文件不存在: {reducer_path}")
        return False
    
    # 构建Hadoop Streaming命令
    # hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar
    hadoop_home = os.environ.get('HADOOP_HOME', '')
    
    # 尝试找到hadoop-streaming jar文件
    streaming_jar = None
    possible_paths = [
        os.path.join(hadoop_home, 'share', 'hadoop', 'tools', 'lib', 'hadoop-streaming-*.jar'),
        '/usr/local/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar',
        '/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar',
    ]
    
    import glob
    for path_pattern in possible_paths:
        matches = glob.glob(path_pattern)
        if matches:
            streaming_jar = matches[0]
            break
    
    if not streaming_jar:
        # 尝试使用hadoop classpath找到
        try:
            result = subprocess.run(['hadoop', 'classpath'], 
                                  capture_output=True, 
                                  text=True, 
                                  timeout=10)
            if result.returncode == 0:
                classpath = result.stdout.strip()
                # 在classpath中查找streaming jar
                for cp_dir in classpath.split(':'):
                    matches = glob.glob(os.path.join(cp_dir, 'hadoop-streaming*.jar'))
                    if matches:
                        streaming_jar = matches[0]
                        break
        except:
            pass
    
    if not streaming_jar:
        print("警告: 未找到hadoop-streaming jar文件")
        print("请手动指定HADOOP_HOME环境变量或streaming jar路径")
        print("\n使用以下命令手动运行:")
        print(f"hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \\")
        print(f"  -mapper {mapper_path} \\")
        print(f"  -reducer {reducer_path} \\")
        print(f"  -input {input_path} \\")
        print(f"  -output {output_path}")
        return False
    
    # 构建完整命令
    cmd = [
        'hadoop', 'jar', streaming_jar,
        '-mapper', f'python3 {mapper_path}',
        '-reducer', f'python3 {reducer_path}',
        '-input', input_path,
        '-output', output_path,
        '-file', mapper_path,
        '-file', reducer_path
    ]
    
    print("="*60)
    print("运行Hadoop Streaming WordCount作业")
    print("="*60)
    print(f"输入路径: {input_path}")
    print(f"输出路径: {output_path}")
    print(f"Mapper: {mapper_path}")
    print(f"Reducer: {reducer_path}")
    print(f"Streaming JAR: {streaming_jar}")
    print("="*60)
    print("\n执行命令:")
    print(' '.join(cmd))
    print("\n" + "="*60 + "\n")
    
    # 执行命令
    try:
        result = subprocess.run(cmd, check=True)
        print("\n✓ WordCount作业执行成功！")
        print(f"结果保存在: {output_path}")
        return True
    except subprocess.CalledProcessError as e:
        print(f"\n✗ WordCount作业执行失败: {e}")
        return False
    except Exception as e:
        print(f"\n✗ 执行时出错: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description='运行Hadoop Streaming WordCount作业')
    parser.add_argument('input', help='HDFS输入路径')
    parser.add_argument('output', help='HDFS输出路径')
    parser.add_argument('--mapper', default='mapper.py', help='Mapper脚本路径 (默认: mapper.py)')
    parser.add_argument('--reducer', default='reducer.py', help='Reducer脚本路径 (默认: reducer.py)')
    parser.add_argument('--check-only', action='store_true', help='仅检查Hadoop环境，不运行作业')
    
    args = parser.parse_args()
    
    # 检查Hadoop环境
    if not check_hadoop():
        sys.exit(1)
    
    if args.check_only:
        print("\nHadoop环境检查通过！")
        sys.exit(0)
    
    # 运行WordCount作业
    success = run_wordcount(args.input, args.output, args.mapper, args.reducer)
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()

