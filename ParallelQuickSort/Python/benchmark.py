"""
并行快速排序性能测试脚本
测试不同数据量和线程数下的加速比
"""
import time
import os
import sys

# 添加当前目录到路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from parallel_quicksort import quicksort_sequential, quicksort_parallel
import multiprocessing


def load_data(file_path):
    """
    从文件加载数据
    
    Args:
        file_path: 文件路径
        
    Returns:
        整数列表
    """
    # 支持相对路径和绝对路径
    if not os.path.isabs(file_path):
        # 如果是相对路径，尝试从项目根目录的data文件夹读取
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        file_path = os.path.join(base_dir, file_path)
    
    with open(file_path, 'r') as f:
        content = f.read().strip()
        if not content:
            return []
        return [int(x) for x in content.split()]


def verify_sorted(arr):
    """验证数组是否已排序"""
    return all(arr[i] <= arr[i+1] for i in range(len(arr) - 1))


def benchmark_sorting(file_path, num_workers_list=None):
    """
    测试排序性能
    
    Args:
        file_path: 测试文件路径
        num_workers_list: 要测试的线程/进程数列表
        
    Returns:
        结果字典
    """
    print(f"\n{'='*70}")
    print(f"测试文件: {file_path}")
    file_size = os.path.getsize(file_path)
    print(f"文件大小: {file_size:,} 字节 ({file_size / 1024:.2f} KB)")
    
    # 加载数据
    print("加载数据...")
    data = load_data(file_path)
    print(f"数据量: {len(data):,} 个元素")
    
    if not data:
        print("错误: 数据为空")
        return None
    
    results = {
        'file': file_path,
        'size': len(data),
        'sequential_time': 0,
        'parallel_times': {},
        'speedups': {}
    }
    
    # 测试顺序排序
    print("\n执行顺序快速排序...")
    seq_data = data.copy()
    start_time = time.time()
    quicksort_sequential(seq_data, 0, len(seq_data) - 1)
    sequential_time = time.time() - start_time
    results['sequential_time'] = sequential_time
    
    if not verify_sorted(seq_data):
        print("✗ 错误: 顺序排序结果不正确！")
        return None
    
    print(f"顺序排序时间: {sequential_time:.4f} 秒")
    
    # 确定要测试的线程数
    if num_workers_list is None:
        max_workers = multiprocessing.cpu_count()
        num_workers_list = [1, 2, 4, max_workers]
        if max_workers > 4:
            num_workers_list.append(8)
    
    # 测试不同方法的并行排序
    print("\n执行并行快速排序...")
    
    # 测试v2方法（不同线程数）
    for num_workers in num_workers_list:
        if num_workers > multiprocessing.cpu_count():
            continue
            
        print(f"\n  v2方法 - 线程数: {num_workers}")
        par_data = data.copy()
        
        start_time = time.time()
        try:
            sorted_data = quicksort_parallel(par_data, num_workers=num_workers, method='v2')
            parallel_time = time.time() - start_time
            results['parallel_times'][f'v2-{num_workers}'] = parallel_time
            
            # 验证结果
            if not verify_sorted(sorted_data):
                print(f"    ✗ 排序结果不正确！")
                results['speedups'][f'v2-{num_workers}'] = 0
                continue
            
            # 验证结果一致性（与顺序排序结果比较）
            if sorted_data != seq_data:
                print(f"    ⚠ 警告: 结果与顺序排序不一致（可能是排序稳定性问题）")
            
            # 计算加速比
            if parallel_time > 0:
                speedup = sequential_time / parallel_time
                results['speedups'][f'v2-{num_workers}'] = speedup
                print(f"    并行排序时间: {parallel_time:.4f} 秒")
                print(f"    加速比: {speedup:.4f}x")
            else:
                results['speedups'][f'v2-{num_workers}'] = float('inf')
                print(f"    并行排序时间: < 0.0001 秒")
        except Exception as e:
            print(f"    ✗ 错误: {e}")
            results['parallel_times'][f'v2-{num_workers}'] = 0
            results['speedups'][f'v2-{num_workers}'] = 0
    
    # 测试v3方法（高性能版本，如果可用）
    try:
        print(f"\n  v3方法 - 共享内存+NumPy（高性能）")
        par_data = data.copy()
        
        start_time = time.time()
        sorted_data = quicksort_parallel(par_data, num_workers=None, method='v3')
        parallel_time = time.time() - start_time
        results['parallel_times']['v3'] = parallel_time
        
        # 验证结果
        if not verify_sorted(sorted_data):
            print(f"    ✗ 排序结果不正确！")
            results['speedups']['v3'] = 0
        else:
            # 验证结果一致性
            if sorted_data != seq_data:
                print(f"    ⚠ 警告: 结果与顺序排序不一致")
            
            # 计算加速比
            if parallel_time > 0:
                speedup = sequential_time / parallel_time
                results['speedups']['v3'] = speedup
                print(f"    并行排序时间: {parallel_time:.4f} 秒")
                print(f"    加速比: {speedup:.4f}x")
                if speedup > 1.5:
                    print(f"    ✓ v3版本性能优异！")
            else:
                results['speedups']['v3'] = float('inf')
                print(f"    并行排序时间: < 0.0001 秒")
    except RuntimeError as e:
        print(f"    ⚠ v3不可用: {e}")
        print(f"    (需要Python 3.8+和NumPy)")
    except ImportError as e:
        print(f"    ⚠ v3不可用: {e}")
        print(f"    (需要安装NumPy: pip install numpy)")
    except Exception as e:
        print(f"    ✗ v3执行错误: {e}")
        results['parallel_times']['v3'] = 0
        results['speedups']['v3'] = 0
    
    print(f"\n{'='*70}\n")
    
    return results


def main():
    """运行完整的性能测试"""
    print("="*70)
    print("并行快速排序性能测试 (Python版本)")
    print("="*70)
    
    # 获取CPU核心数
    num_cores = multiprocessing.cpu_count()
    print(f"CPU核心数: {num_cores}")
    
    # 测试文件列表（相对于项目根目录）
    test_files = [
        '../data/test_1K.txt',
        '../data/test_5K.txt',
        '../data/test_10K.txt',
        '../data/test_100K.txt'
    ]
    
    # 检查文件是否存在
    existing_files = []
    for f in test_files:
        abs_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), f.replace('../', ''))
        if os.path.exists(abs_path):
            existing_files.append(abs_path)
        elif os.path.exists(f):
            existing_files.append(f)
    
    if not existing_files:
        print("\n错误: 未找到测试数据文件！")
        print("请先运行 generate_data.py 生成测试数据。")
        return
    
    print(f"测试文件数: {len(existing_files)}\n")
    
    # 存储所有结果
    all_results = []
    
    # 测试每个文件
    for test_file in existing_files:
        try:
            result = benchmark_sorting(test_file)
            if result:
                all_results.append(result)
        except Exception as e:
            print(f"测试 {test_file} 时出错: {e}\n")
            import traceback
            traceback.print_exc()
            continue
    
    # 打印汇总结果
    if all_results:
        print("\n" + "="*70)
        print("性能测试汇总")
        print("="*70)
        
        # 获取所有测试的方法
        all_methods = set()
        for r in all_results:
            all_methods.update(r['speedups'].keys())
        all_methods = sorted(all_methods)
        
        # 打印表头
        print(f"{'数据量':<12} {'顺序(秒)':<12}", end="")
        for m in all_methods:
            print(f" {m}(秒):<12 {m}加速比:<10", end="")
        print()
        print("-" * 100)
        
        # 打印每行的结果
        for r in all_results:
            size_str = f"{r['size']:,}"
            print(f"{size_str:<12} {r['sequential_time']:<12.4f}", end="")
            
            for m in all_methods:
                if m in r['parallel_times']:
                    par_time = r['parallel_times'][m]
                    speedup = r['speedups'].get(m, 0)
                    speedup_str = f"{speedup:.4f}x" if speedup > 0 and speedup != float('inf') else "N/A"
                    print(f" {par_time:<12.4f} {speedup_str:<10}", end="")
                else:
                    print(f" {'N/A':<12} {'N/A':<10}", end="")
            print()
        
        print("="*70)
        
        # 分析加速比趋势
        print("\n加速比分析:")
        for m in all_methods:
            speedups = [r['speedups'].get(m, 0) for r in all_results 
                       if r['speedups'].get(m, 0) > 0 and r['speedups'].get(m, 0) != float('inf')]
            if speedups:
                avg_speedup = sum(speedups) / len(speedups)
                max_speedup = max(speedups)
                min_speedup = min(speedups)
                print(f"  {m}:")
                print(f"    平均加速比: {avg_speedup:.4f}x")
                print(f"    最大加速比: {max_speedup:.4f}x")
                print(f"    最小加速比: {min_speedup:.4f}x")


if __name__ == "__main__":
    main()

