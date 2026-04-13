"""
生成不同大小的测试数据
用于快速排序性能测试
"""
import random
import os


def generate_data(size, output_file, min_val=1, max_val=1000000):
    """
    生成指定大小的随机整数数组
    
    Args:
        size: 数组大小
        output_file: 输出文件路径
        min_val: 最小值
        max_val: 最大值
    """
    print(f"生成 {size:,} 个随机整数...")
    
    # 生成随机数据
    data = [random.randint(min_val, max_val) for _ in range(size)]
    
    # 保存到文件
    with open(output_file, 'w') as f:
        f.write(' '.join(map(str, data)))
    
    file_size = os.path.getsize(output_file)
    print(f"  文件: {output_file}")
    print(f"  大小: {file_size:,} 字节 ({file_size / 1024:.2f} KB)")
    print(f"  数据范围: [{min_val}, {max_val}]\n")


def main():
    """生成不同大小的测试数据"""
    # 创建data目录（相对于项目根目录）
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    data_dir = os.path.join(base_dir, 'data')
    os.makedirs(data_dir, exist_ok=True)
    
    # 定义不同大小的数据
    sizes = {
        '1K': 1000,
        '5K': 5000,
        '10K': 10000,
        '100K': 100000,
        '1M': 1000000,      # 1百万（推荐用于观察并行加速）
        '10M': 10000000     # 1千万（大数据量测试）
    }
    
    print("="*60)
    print("生成快速排序测试数据")
    print("="*60)
    print()
    
    for name, size in sizes.items():
        output_file = os.path.join(data_dir, f"test_{name}.txt")
        generate_data(size, output_file)
    
    print("="*60)
    print("所有测试数据生成完成！")
    print("="*60)


if __name__ == "__main__":
    main()

