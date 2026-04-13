#!/usr/bin/env python3
"""
测试Hadoop Streaming的Mapper和Reducer
可以在没有Hadoop环境的情况下测试逻辑是否正确
"""
import subprocess
import sys
import os


def test_mapper_reducer():
    """测试mapper和reducer的组合"""
    
    # 测试数据
    test_input = [
        "Hello World",
        "Hello Python",
        "Python is great",
        "World is beautiful"
    ]
    
    print("="*60)
    print("测试Hadoop Streaming Mapper和Reducer")
    print("="*60)
    print("\n输入数据:")
    for line in test_input:
        print(f"  {line}")
    
    # 获取脚本目录
    script_dir = os.path.dirname(os.path.abspath(__file__))
    mapper_path = os.path.join(script_dir, 'mapper.py')
    reducer_path = os.path.join(script_dir, 'reducer.py')
    
    # 运行mapper
    print("\n运行Mapper...")
    mapper_process = subprocess.Popen(
        [sys.executable, mapper_path],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    
    mapper_output, mapper_error = mapper_process.communicate('\n'.join(test_input))
    
    if mapper_process.returncode != 0:
        print(f"✗ Mapper执行失败: {mapper_error}")
        return False
    
    print("Mapper输出:")
    mapper_lines = [line for line in mapper_output.strip().split('\n') if line]
    for line in mapper_lines[:10]:  # 只显示前10行
        print(f"  {line}")
    if len(mapper_lines) > 10:
        print(f"  ... (共{len(mapper_lines)}行)")
    
    # 对mapper输出排序（模拟Hadoop的shuffle阶段）
    print("\nShuffle阶段（排序）...")
    sorted_lines = sorted(mapper_lines)
    
    # 运行reducer
    print("\n运行Reducer...")
    reducer_process = subprocess.Popen(
        [sys.executable, reducer_path],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    
    reducer_output, reducer_error = reducer_process.communicate('\n'.join(sorted_lines))
    
    if reducer_process.returncode != 0:
        print(f"✗ Reducer执行失败: {reducer_error}")
        return False
    
    print("Reducer输出（WordCount结果）:")
    reducer_lines = [line for line in reducer_output.strip().split('\n') if line]
    for line in reducer_lines:
        word, count = line.split('\t')
        print(f"  {word}: {count}")
    
    # 验证结果
    print("\n验证结果...")
    expected_words = {
        'hello': 2,
        'world': 2,
        'python': 2,
        'is': 2,
        'great': 1,
        'beautiful': 1
    }
    
    result_dict = {}
    for line in reducer_lines:
        word, count = line.split('\t')
        result_dict[word] = int(count)
    
    all_match = True
    for word, expected_count in expected_words.items():
        actual_count = result_dict.get(word, 0)
        if actual_count != expected_count:
            print(f"✗ {word}: 期望 {expected_count}, 实际 {actual_count}")
            all_match = False
        else:
            print(f"✓ {word}: {actual_count}")
    
    if all_match:
        print("\n✓ 所有测试通过！")
        return True
    else:
        print("\n✗ 测试失败")
        return False


if __name__ == "__main__":
    success = test_mapper_reducer()
    sys.exit(0 if success else 1)

