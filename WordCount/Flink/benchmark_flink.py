"""
Flink WordCount性能测试脚本
对比顺序执行、Flink本地模式和Flink集群模式的性能
"""

import os
import sys
import time
import subprocess
import re
from pathlib import Path
import argparse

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


def wordcount_sequential(input_file):
    """
    顺序执行WordCount（保留作为参考，但新的实验设计不使用）
    新的实验设计使用 Flink parallelism=1 作为串行基准
    """
    word_count = {}
    
    start_time = time.time()
    
    with open(input_file, 'r', encoding='utf-8') as f:
        for line in f:
            words = line.strip().split()
            for word in words:
                word = word.lower().strip()
                if word:
                    word_count[word] = word_count.get(word, 0) + 1
    
    elapsed_time = time.time() - start_time
    
    return word_count, elapsed_time


def wordcount_flink(input_file, output_file, parallelism=None, local=True):
    """使用Flink执行WordCount（使用内部精确计时）"""
    script_path = Path(__file__).parent / 'wordcount_flink.py'
    
    cmd = [sys.executable, str(script_path),
           '--input', str(input_file),
           '--output', str(output_file)]
    
    if parallelism:
        cmd.extend(['--parallelism', str(parallelism)])
    
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding='utf-8',
            errors='replace',  # 使用 replace 模式，避免编码错误导致程序崩溃
            timeout=3600  # 1小时超时
        )
        
        if result.returncode != 0:
            print(f"Flink执行失败: {result.stderr}", file=sys.stderr)
            return None, 0, False
        
        # 从 stderr 中解析纯执行时间（排除 JVM 启动开销）
        pure_execution_time = None
        time_pattern = r'\[PURE_EXECUTION_TIME\]\s+(\d+\.?\d*)'
        match = re.search(time_pattern, result.stderr)
        if match:
            pure_execution_time = float(match.group(1))
        else:
            # 如果解析失败，返回失败状态（因为我们需要精确的执行时间）
            print("警告: 无法解析内部执行时间", file=sys.stderr)
            return None, 0, False
        
        # 读取结果
        word_count = {}
        output_path = Path(output_file)
        if output_path.exists():
            lines = read_flink_output(output_path)
            for line in lines:
                parts = line.strip().split('\t')
                if len(parts) >= 2:
                    word = parts[0]
                    count = int(parts[1])
                    word_count[word] = count
        
        if pure_execution_time is None:
            # 如果解析失败，返回失败状态
            return None, 0, False
        
        return word_count, pure_execution_time, True
    except subprocess.TimeoutExpired:
        print("Flink执行超时", file=sys.stderr)
        return None, 0, False
    except Exception as e:
        print(f"Flink执行出错: {e}", file=sys.stderr)
        return None, 0, False


def compare_results(result1, result2):
    """比较两个结果是否一致"""
    if result1 is None or result2 is None:
        return False
    
    if set(result1.keys()) != set(result2.keys()):
        return False
    
    for word in result1:
        if result1[word] != result2[word]:
            return False
    
    return True


def format_time(seconds):
    """格式化时间显示"""
    if seconds < 1:
        return f"{seconds * 1000:.2f} ms"
    elif seconds < 60:
        return f"{seconds:.2f} s"
    else:
        minutes = int(seconds // 60)
        secs = seconds % 60
        return f"{minutes}m {secs:.2f}s"


def main():
    parser = argparse.ArgumentParser(
        description='Flink WordCount性能测试',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument('--data-dir', type=str, default='../data',
                        help='测试数据目录（默认: ../data）')
    parser.add_argument('--output-dir', type=str, default='results',
                        help='结果输出目录（默认: results）')
    parser.add_argument('--parallelism-values', '-p', nargs='+', type=int,
                        default=[1, 4],
                        help='要测试的并行度列表（默认: 1 4）。1 代表串行，其他代表并行')
    parser.add_argument('--sizes', nargs='+', 
                        default=['1K', '1M', '10M','100M'],
                        help='要测试的数据大小（默认: 1K 1M 10M 100M）')
    parser.add_argument('--include-sequential', action='store_true',
                        help='包含 Python 原生顺序执行作为参考（可选）')
    
    args = parser.parse_args()
    
    # 创建输出目录
    output_dir = Path(args.output_dir)
    output_dir.mkdir(exist_ok=True)
    
    data_dir = Path(args.data_dir)
    
    print("=" * 80)
    print("Flink WordCount 性能测试（串行 vs 并行）")
    print("=" * 80)
    print(f"测试并行度: {args.parallelism_values}")
    print(f"说明: 并行度=1 代表串行（单线程），并行度>1 代表并行（多线程）")
    print()
    
    # 确保包含并行度 1（作为串行基准）
    parallelism_values = sorted(set([1] + args.parallelism_values))
    
    results_summary = []
    
    # 可选：Python 原生顺序执行（作为参考）
    python_seq_result = None
    python_seq_time = 0
    
    # 测试不同大小的数据
    for size in args.sizes:
        input_file = data_dir / f'test_{size}.txt'
        
        if not input_file.exists():
            print(f"⚠ 跳过 {size}: 文件不存在 ({input_file})")
            continue
        
        print("-" * 80)
        print(f"测试数据: {size}")
        print(f"文件路径: {input_file}")
        
        # 获取文件大小
        file_size = input_file.stat().st_size
        print(f"文件大小: {file_size / 1024 / 1024:.2f} MB")
        print()
        
        # 可选：Python 原生顺序执行（作为参考）
        if args.include_sequential:
            print("0. Python 原生顺序执行（参考）...")
            try:
                python_seq_result, python_seq_time = wordcount_sequential(input_file)
                print(f"   [OK] 完成，耗时: {format_time(python_seq_time)}")
                print(f"   单词种类数: {len(python_seq_result)}")
            except Exception as e:
                print(f"   [FAIL] 失败: {e}")
                python_seq_time = 0
            print()
        
        # 存储不同并行度的结果
        parallelism_results = {}
        baseline_result = None
        
        # 测试不同并行度
        test_num = 1 if not args.include_sequential else 2
        for parallelism in parallelism_values:
            test_name = "串行" if parallelism == 1 else f"并行(P={parallelism})"
            print(f"{test_num}. Flink {test_name} (并行度={parallelism})...")
            output_file = output_dir / f'flink_result_{size}_p{parallelism}.txt'
            test_num += 1
            
            try:
                result, elapsed_time, success = wordcount_flink(
                    input_file, output_file, parallelism, local=True
                )
                
                if success:
                    print(f"   [OK] 完成，耗时: {format_time(elapsed_time)}")
                    if result:
                        print(f"   单词种类数: {len(result)}")
                    
                    parallelism_results[parallelism] = {
                        'time': elapsed_time,
                        'result': result,
                        'success': True
                    }
                    
                    # 验证结果一致性（与并行度1的结果对比）
                    if parallelism == 1:
                        baseline_result = result
                    elif baseline_result:
                        if compare_results(baseline_result, result):
                            print("   [OK] 结果验证: 与串行(P=1)结果一致")
                        else:
                            print("   [FAIL] 结果验证: 与串行(P=1)结果不一致！")
                else:
                    print(f"   [FAIL] 失败")
                    parallelism_results[parallelism] = {
                        'time': 0,
                        'result': None,
                        'success': False
                    }
            except Exception as e:
                print(f"   [FAIL] 出错: {e}")
                parallelism_results[parallelism] = {
                    'time': 0,
                    'result': None,
                    'success': False
                }
            
            print()
        
        # 计算加速比（相对于 P=1）
        if 1 in parallelism_results and parallelism_results[1]['success']:
            baseline_time = parallelism_results[1]['time']
            
            print("性能分析（相对于 Flink 串行 P=1）:")
            print(f"  Flink 串行 (P=1): {format_time(baseline_time)}")
            if args.include_sequential and python_seq_time > 0:
                print(f"  Python 原生顺序: {format_time(python_seq_time)} (参考)")
            
            for p in parallelism_values:
                if p == 1:
                    continue
                if p in parallelism_results and parallelism_results[p]['success']:
                    p_time = parallelism_results[p]['time']
                    speedup = baseline_time / p_time if p_time > 0 else 0
                    print(f"  Flink 并行 (P={p}): {format_time(p_time)}, 加速比: {speedup:.2f}x")
                    if speedup > 1.0:
                        print(f"    → 并行比串行快 {speedup:.2f} 倍")
                    elif speedup > 0:
                        print(f"    → 串行比并行快 {1.0/speedup:.2f} 倍")
        
        # 保存结果
        result_entry = {
            'size': size,
            'python_seq_time': python_seq_time if args.include_sequential else 0,
            'parallelism_results': parallelism_results
        }
        results_summary.append(result_entry)
        
        print()
    
    # 总结
    print("=" * 80)
    print("测试总结")
    print("=" * 80)
    
    # 构建表头
    header_parts = ['数据大小']
    if args.include_sequential:
        header_parts.append('Python顺序')
    for p in parallelism_values:
        header_parts.append(f'Flink P={p}')
    for p in parallelism_values:
        if p > 1:
            header_parts.append(f'加速比(P={p})')
    
    header = ' | '.join([f'{h:<15}' for h in header_parts])
    print(header)
    print("-" * len(header))
    
    for result in results_summary:
        row_parts = [result['size']]
        
        # Python 顺序时间（如果包含）
        if args.include_sequential:
            python_time = result['python_seq_time']
            row_parts.append(format_time(python_time) if python_time > 0 else 'N/A')
        
        # 各并行度的时间
        baseline_time = None
        for p in parallelism_values:
            if p in result['parallelism_results'] and result['parallelism_results'][p]['success']:
                p_time = result['parallelism_results'][p]['time']
                row_parts.append(format_time(p_time))
                if p == 1:
                    baseline_time = p_time
            else:
                row_parts.append('N/A')
        
        # 加速比（相对于 P=1）
        if baseline_time and baseline_time > 0:
            for p in parallelism_values:
                if p > 1:
                    if p in result['parallelism_results'] and result['parallelism_results'][p]['success']:
                        p_time = result['parallelism_results'][p]['time']
                        speedup = baseline_time / p_time if p_time > 0 else 0
                        row_parts.append(f"{speedup:.2f}x" if speedup > 0 else 'N/A')
                    else:
                        row_parts.append('N/A')
        
        row = ' | '.join([f'{str(p):<15}' for p in row_parts])
        print(row)
    
    print("=" * 80)
    
    # 保存结果到文件
    summary_file = output_dir / 'benchmark_summary.txt'
    with open(summary_file, 'w', encoding='utf-8') as f:
        f.write("Flink WordCount 性能测试总结（串行 vs 并行）\n")
        f.write("=" * 80 + "\n")
        f.write(f"测试并行度: {parallelism_values}\n")
        f.write("说明: 并行度=1 代表串行（单线程），并行度>1 代表并行（多线程）\n")
        f.write("加速比 = Flink(P=1)时间 / Flink(P=N)时间\n")
        f.write("=" * 80 + "\n\n")
        
        f.write(header + "\n")
        f.write("-" * len(header) + "\n")
        
        for result in results_summary:
            row_parts = [result['size']]
            
            if args.include_sequential:
                python_time = result['python_seq_time']
                row_parts.append(format_time(python_time) if python_time > 0 else 'N/A')
            
            baseline_time = None
            for p in parallelism_values:
                if p in result['parallelism_results'] and result['parallelism_results'][p]['success']:
                    p_time = result['parallelism_results'][p]['time']
                    row_parts.append(format_time(p_time))
                    if p == 1:
                        baseline_time = p_time
                else:
                    row_parts.append('N/A')
            
            if baseline_time and baseline_time > 0:
                for p in parallelism_values:
                    if p > 1:
                        if p in result['parallelism_results'] and result['parallelism_results'][p]['success']:
                            p_time = result['parallelism_results'][p]['time']
                            speedup = baseline_time / p_time if p_time > 0 else 0
                            row_parts.append(f"{speedup:.2f}x" if speedup > 0 else 'N/A')
                        else:
                            row_parts.append('N/A')
            
            row = ' | '.join([f'{str(p):<15}' for p in row_parts])
            f.write(row + "\n")
    
    print(f"\n测试总结已保存到: {summary_file}")


if __name__ == '__main__':
    main()

