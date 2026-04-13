#!/usr/bin/env python3
"""
Hadoop WordCount性能测试脚本
测试在不同数据量下的加速比
"""
import os
import sys
import time
import subprocess
import argparse
import re


def wordcount_sequential(data: list) -> dict:
    """
    顺序执行的WordCount（用于性能对比）
    
    Args:
        data: 输入数据列表（每行文本）
        
    Returns:
        单词频率字典
    """
    word_count = {}
    for line in data:
        words = re.findall(r'\b[a-zA-Z0-9]+\b', line.lower())
        for word in words:
            word_count[word] = word_count.get(word, 0) + 1
    return word_count


def check_hadoop():
    """检查Hadoop是否可用"""
    try:
        result = subprocess.run(['hadoop', 'version'], 
                              capture_output=True, 
                              text=True, 
                              timeout=10)
        return result.returncode == 0
    except:
        return False


def upload_to_hdfs(local_path, hdfs_path):
    """
    上传本地文件到HDFS
    
    Args:
        local_path: 本地文件路径
        hdfs_path: HDFS路径
        
    Returns:
        是否成功
    """
    # 检查文件是否存在
    if not os.path.exists(local_path):
        print(f"错误: 本地文件不存在: {local_path}")
        return False
    
    # 创建HDFS目录（如果不存在）
    hdfs_dir = os.path.dirname(hdfs_path)
    try:
        subprocess.run(['hdfs', 'dfs', '-mkdir', '-p', hdfs_dir], 
                      check=True, 
                      capture_output=True)
    except:
        pass  # 目录可能已存在
    
    # 删除已存在的HDFS文件
    try:
        subprocess.run(['hdfs', 'dfs', '-rm', '-r', '-f', hdfs_path], 
                      capture_output=True)
    except:
        pass
    
    # 上传文件
    print(f"上传文件到HDFS: {local_path} -> {hdfs_path}")
    try:
        result = subprocess.run(['hdfs', 'dfs', '-put', local_path, hdfs_path], 
                              check=True, 
                              capture_output=True, 
                              text=True)
        print("✓ 上传成功")
        return True
    except subprocess.CalledProcessError as e:
        print(f"✗ 上传失败: {e.stderr}")
        return False


def download_from_hdfs(hdfs_path, local_path):
    """
    从HDFS下载文件到本地
    
    Args:
        hdfs_path: HDFS路径
        local_path: 本地文件路径
        
    Returns:
        是否成功
    """
    # 确保本地目录存在
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    
    print(f"从HDFS下载文件: {hdfs_path} -> {local_path}")
    try:
        result = subprocess.run(['hdfs', 'dfs', '-get', hdfs_path, local_path], 
                              check=True, 
                              capture_output=True, 
                              text=True)
        print("✓ 下载成功")
        return True
    except subprocess.CalledProcessError as e:
        print(f"✗ 下载失败: {e.stderr}")
        return False


def run_hadoop_wordcount(input_hdfs, output_hdfs):
    """
    运行Hadoop WordCount作业
    
    Args:
        input_hdfs: HDFS输入路径
        output_hdfs: HDFS输出路径
        
    Returns:
        (success, execution_time)元组
    """
    script_dir = os.path.dirname(os.path.abspath(__file__))
    mapper_path = os.path.join(script_dir, 'mapper.py')
    reducer_path = os.path.join(script_dir, 'reducer.py')
    
    # 删除已存在的输出目录
    try:
        subprocess.run(['hdfs', 'dfs', '-rm', '-r', '-f', output_hdfs], 
                      capture_output=True)
    except:
        pass
    
    # 查找hadoop-streaming jar
    hadoop_home = os.environ.get('HADOOP_HOME', '')
    import glob
    streaming_jar = None
    
    possible_paths = [
        os.path.join(hadoop_home, 'share', 'hadoop', 'tools', 'lib', 'hadoop-streaming-*.jar'),
    ]
    
    for path_pattern in possible_paths:
        matches = glob.glob(path_pattern)
        if matches:
            streaming_jar = matches[0]
            break
    
    if not streaming_jar:
        try:
            result = subprocess.run(['hadoop', 'classpath'], 
                                  capture_output=True, 
                                  text=True, 
                                  timeout=10)
            if result.returncode == 0:
                classpath = result.stdout.strip()
                for cp_dir in classpath.split(':'):
                    matches = glob.glob(os.path.join(cp_dir, 'hadoop-streaming*.jar'))
                    if matches:
                        streaming_jar = matches[0]
                        break
        except:
            pass
    
    if not streaming_jar:
        print("错误: 未找到hadoop-streaming jar文件")
        return False, 0
    
    # 构建命令
    cmd = [
        'hadoop', 'jar', streaming_jar,
        '-mapper', f'python3 {mapper_path}',
        '-reducer', f'python3 {reducer_path}',
        '-input', input_hdfs,
        '-output', output_hdfs,
        '-file', mapper_path,
        '-file', reducer_path
    ]
    
    print(f"\n运行Hadoop作业...")
    start_time = time.time()
    
    try:
        result = subprocess.run(cmd, 
                              check=True, 
                              capture_output=True, 
                              text=True,
                              timeout=3600)  # 1小时超时
        execution_time = time.time() - start_time
        print("✓ Hadoop作业执行成功")
        return True, execution_time
    except subprocess.TimeoutExpired:
        print("✗ Hadoop作业超时")
        return False, 0
    except subprocess.CalledProcessError as e:
        execution_time = time.time() - start_time
        print(f"✗ Hadoop作业执行失败")
        print(f"错误信息: {e.stderr[:500]}")  # 只显示前500字符
        return False, execution_time


def parse_hadoop_output(output_hdfs, local_output):
    """
    解析Hadoop输出结果
    
    Args:
        output_hdfs: HDFS输出路径
        local_output: 本地输出文件路径
        
    Returns:
        单词频率字典
    """
    # 下载结果文件
    result_file = os.path.join(output_hdfs, 'part-00000')
    if not download_from_hdfs(result_file, local_output):
        return {}
    
    # 解析结果
    word_count = {}
    try:
        with open(local_output, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                parts = line.split('\t')
                if len(parts) == 2:
                    word, count = parts
                    word_count[word] = int(count)
    except Exception as e:
        print(f"解析结果时出错: {e}")
        return {}
    
    return word_count


def benchmark_hadoop_wordcount(local_file, hdfs_base='/user/hadoop/wordcount'):
    """
    测试Hadoop WordCount性能
    
    Args:
        local_file: 本地测试文件路径
        hdfs_base: HDFS基础路径
        
    Returns:
        (sequential_time, hadoop_time, speedup)元组
    """
    # 支持相对路径
    if not os.path.isabs(local_file):
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        local_file = os.path.join(base_dir, local_file)
    
    print(f"\n{'='*60}")
    print(f"测试文件: {local_file}")
    file_size = os.path.getsize(local_file)
    print(f"文件大小: {file_size:,} 字节 ({file_size / (1024*1024):.2f} MB)")
    
    # 加载数据用于顺序执行
    print("\n加载数据...")
    with open(local_file, 'r', encoding='utf-8') as f:
        data = f.readlines()
    print(f"数据行数: {len(data):,}")
    
    # 测试顺序执行
    print("\n执行顺序WordCount...")
    start_time = time.time()
    sequential_result = wordcount_sequential(data)
    sequential_time = time.time() - start_time
    print(f"顺序执行时间: {sequential_time:.4f} 秒")
    print(f"统计到 {len(sequential_result)} 个不同的单词")
    
    # 准备HDFS路径
    filename = os.path.basename(local_file)
    input_hdfs = f"{hdfs_base}/input/{filename}"
    output_hdfs = f"{hdfs_base}/output/{filename}"
    
    # 上传文件到HDFS
    if not upload_to_hdfs(local_file, input_hdfs):
        return sequential_time, 0, 0
    
    # 运行Hadoop作业
    success, hadoop_time = run_hadoop_wordcount(input_hdfs, output_hdfs)
    
    if not success:
        print("Hadoop作业失败，无法计算加速比")
        return sequential_time, 0, 0
    
    print(f"Hadoop执行时间: {hadoop_time:.4f} 秒")
    
    # 解析Hadoop结果
    local_output = f"results/{filename}_hadoop_result.txt"
    os.makedirs('results', exist_ok=True)
    hadoop_result = parse_hadoop_output(output_hdfs, local_output)
    
    if hadoop_result:
        print(f"统计到 {len(hadoop_result)} 个不同的单词")
        
        # 验证结果一致性
        if set(sequential_result.keys()) == set(hadoop_result.keys()):
            all_match = all(sequential_result[k] == hadoop_result[k] 
                          for k in sequential_result.keys())
            if all_match:
                print("✓ 结果验证: 顺序执行和Hadoop结果一致")
            else:
                print("✗ 结果验证: 结果不一致！")
        else:
            print("✗ 结果验证: 单词集合不一致！")
    
    # 计算加速比
    if hadoop_time > 0:
        speedup = sequential_time / hadoop_time
        print(f"\n加速比: {speedup:.4f}x")
        if speedup > 1:
            print(f"Hadoop比顺序执行快 {speedup:.2f} 倍")
        elif speedup < 1:
            print(f"顺序执行比Hadoop快 {1/speedup:.2f} 倍")
        else:
            print("性能相当")
    else:
        speedup = 0
        print("\n无法计算加速比")
    
    print(f"{'='*60}\n")
    
    return sequential_time, hadoop_time, speedup


def main():
    parser = argparse.ArgumentParser(description='Hadoop WordCount性能测试')
    parser.add_argument('--hdfs-base', default='/user/hadoop/wordcount',
                       help='HDFS基础路径 (默认: /user/hadoop/wordcount)')
    parser.add_argument('--files', nargs='+',
                       help='指定要测试的文件列表')
    
    args = parser.parse_args()
    
    # 检查Hadoop环境
    print("检查Hadoop环境...")
    if not check_hadoop():
        print("错误: Hadoop未安装或不可用")
        print("请确保Hadoop已正确安装并配置")
        sys.exit(1)
    print("✓ Hadoop环境检查通过\n")
    
    # 确定测试文件
    if args.files:
        test_files = args.files
    else:
        # 默认测试文件（相对于项目根目录）
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        test_files = [
            os.path.join(base_dir, 'data', 'test_1K.txt'),
            os.path.join(base_dir, 'data', 'test_1M.txt'),
            os.path.join(base_dir, 'data', 'test_10M.txt'),
            os.path.join(base_dir, 'data', 'test_100M.txt')
        ]
    
    # 检查文件是否存在
    existing_files = [f for f in test_files if os.path.exists(f)]
    
    if not existing_files:
        print("错误: 未找到测试数据文件！")
        print("请先运行 ../generate_data.py 生成测试数据。")
        sys.exit(1)
    
    print("="*60)
    print("Hadoop WordCount性能测试")
    print("="*60)
    print(f"HDFS基础路径: {args.hdfs_base}")
    print(f"测试文件数: {len(existing_files)}\n")
    
    # 存储结果
    results = []
    
    # 测试每个文件
    for test_file in existing_files:
        try:
            seq_time, hadoop_time, speedup = benchmark_hadoop_wordcount(
                test_file, args.hdfs_base)
            
            if hadoop_time > 0:
                file_size = os.path.getsize(test_file)
                results.append({
                    'file': test_file,
                    'size': file_size,
                    'sequential_time': seq_time,
                    'hadoop_time': hadoop_time,
                    'speedup': speedup
                })
        except Exception as e:
            print(f"测试 {test_file} 时出错: {e}\n")
            import traceback
            traceback.print_exc()
            continue
    
    # 打印汇总结果
    if results:
        print("\n" + "="*60)
        print("性能测试汇总")
        print("="*60)
        print(f"{'文件大小':<15} {'顺序执行(秒)':<15} {'Hadoop(秒)':<15} {'加速比':<10}")
        print("-"*60)
        
        for r in results:
            size_mb = r['size'] / (1024 * 1024)
            if size_mb < 1:
                size_str = f"{r['size']/1024:.2f} KB"
            else:
                size_str = f"{size_mb:.2f} MB"
            
            speedup_str = f"{r['speedup']:.4f}x" if r['speedup'] > 0 else "N/A"
            
            print(f"{size_str:<15} {r['sequential_time']:<15.4f} {r['hadoop_time']:<15.4f} {speedup_str:<10}")
        
        print("="*60)
        
        # 分析加速比趋势
        valid_speedups = [r['speedup'] for r in results if r['speedup'] > 0]
        if valid_speedups:
            avg_speedup = sum(valid_speedups) / len(valid_speedups)
            max_speedup = max(valid_speedups)
            min_speedup = min(valid_speedups)
            print(f"\n加速比分析:")
            print(f"  平均加速比: {avg_speedup:.4f}x")
            print(f"  最大加速比: {max_speedup:.4f}x")
            print(f"  最小加速比: {min_speedup:.4f}x")


if __name__ == "__main__":
    main()

