#!/usr/bin/env python3
"""
本地测试Hadoop Streaming的Mapper和Reducer
可以在没有Hadoop环境的情况下完整测试WordCount功能
支持从文件读取数据并输出结果
"""
import subprocess
import sys
import os
import argparse
from collections import defaultdict


def run_mapper(input_file, mapper_script='mapper.py'):
    """
    运行mapper脚本
    
    Args:
        input_file: 输入文件路径
        mapper_script: mapper脚本路径
        
    Returns:
        mapper输出的行列表
    """
    with open(input_file, 'r', encoding='utf-8') as f:
        input_data = f.read()
    
    mapper_process = subprocess.Popen(
        [sys.executable, mapper_script],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    
    mapper_output, mapper_error = mapper_process.communicate(input_data)
    
    if mapper_process.returncode != 0:
        print(f"错误: Mapper执行失败")
        print(f"错误信息: {mapper_error}")
        return None
    
    return [line for line in mapper_output.strip().split('\n') if line]


def run_reducer(mapper_output_lines, reducer_script='reducer.py'):
    """
    运行reducer脚本
    
    Args:
        mapper_output_lines: mapper输出的行列表（已排序）
        reducer_script: reducer脚本路径
        
    Returns:
        reducer输出的行列表
    """
    reducer_process = subprocess.Popen(
        [sys.executable, reducer_script],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    
    reducer_output, reducer_error = reducer_process.communicate('\n'.join(mapper_output_lines))
    
    if reducer_process.returncode != 0:
        print(f"错误: Reducer执行失败")
        print(f"错误信息: {reducer_error}")
        return None
    
    return [line for line in reducer_output.strip().split('\n') if line]


def wordcount_local(input_file, output_file=None, mapper='mapper.py', reducer='reducer.py'):
    """
    在本地运行完整的WordCount流程（模拟Hadoop Streaming）
    
    Args:
        input_file: 输入文件路径
        output_file: 输出文件路径（可选）
        mapper: mapper脚本路径
        reducer: reducer脚本路径
        
    Returns:
        单词频率字典
    """
    print("="*60)
    print("本地运行Hadoop Streaming WordCount")
    print("="*60)
    print(f"输入文件: {input_file}")
    
    if not os.path.exists(input_file):
        print(f"错误: 输入文件不存在: {input_file}")
        return None
    
    file_size = os.path.getsize(input_file)
    print(f"文件大小: {file_size:,} 字节 ({file_size / (1024*1024):.2f} MB)")
    
    # Map阶段
    print("\n[1/3] Map阶段...")
    mapper_output = run_mapper(input_file, mapper)
    if mapper_output is None:
        return None
    
    print(f"  Map输出: {len(mapper_output)} 个键值对")
    
    # Shuffle阶段（排序）
    print("\n[2/3] Shuffle阶段（排序）...")
    sorted_output = sorted(mapper_output)
    print(f"  排序完成")
    
    # Reduce阶段
    print("\n[3/3] Reduce阶段...")
    reducer_output = run_reducer(sorted_output, reducer)
    if reducer_output is None:
        return None
    
    print(f"  Reduce输出: {len(reducer_output)} 个单词")
    
    # 解析结果
    word_count = {}
    for line in reducer_output:
        parts = line.split('\t')
        if len(parts) == 2:
            word, count = parts
            word_count[word] = int(count)
    
    # 输出结果
    print("\n" + "="*60)
    print("WordCount结果（前20个单词）:")
    print("="*60)
    sorted_words = sorted(word_count.items(), key=lambda x: x[1], reverse=True)
    for word, count in sorted_words[:20]:
        print(f"  {word}: {count}")
    if len(sorted_words) > 20:
        print(f"  ... (共 {len(sorted_words)} 个不同的单词)")
    
    # 保存到文件
    if output_file:
        print(f"\n保存结果到: {output_file}")
        os.makedirs(os.path.dirname(output_file) if os.path.dirname(output_file) else '.', exist_ok=True)
        with open(output_file, 'w', encoding='utf-8') as f:
            for word, count in sorted(word_count.items()):
                f.write(f"{word}\t{count}\n")
        print("✓ 结果已保存")
    
    print("="*60)
    
    return word_count


def main():
    parser = argparse.ArgumentParser(description='本地测试Hadoop Streaming WordCount')
    parser.add_argument('input', help='输入文件路径')
    parser.add_argument('-o', '--output', help='输出文件路径（可选）')
    parser.add_argument('--mapper', default='mapper.py', help='Mapper脚本路径 (默认: mapper.py)')
    parser.add_argument('--reducer', default='reducer.py', help='Reducer脚本路径 (默认: reducer.py)')
    
    args = parser.parse_args()
    
    result = wordcount_local(args.input, args.output, args.mapper, args.reducer)
    
    if result is None:
        sys.exit(1)
    else:
        print(f"\n✓ WordCount完成！统计到 {len(result)} 个不同的单词")
        sys.exit(0)


if __name__ == "__main__":
    main()

