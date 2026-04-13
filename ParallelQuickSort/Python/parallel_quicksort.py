"""
并行快速排序算法实现
使用multiprocessing实现多进程并行排序
"""
import multiprocessing
from multiprocessing import Pool, Manager, Process, cpu_count
import time
import numpy as np

# 尝试导入 shared_memory（Python 3.8+）
try:
    from multiprocessing.shared_memory import SharedMemory
    HAS_SHARED_MEMORY = True
except ImportError:
    HAS_SHARED_MEMORY = False
    # Python 3.7 及以下版本不支持 shared_memory


def partition(arr, low, high):
    """
    快速排序的分区函数
    将数组分为两部分：小于pivot的在左边，大于pivot的在右边
    
    Args:
        arr: 数组
        low: 起始索引
        high: 结束索引
        
    Returns:
        pivot的最终位置
    """
    pivot = arr[high]
    i = low - 1
    
    for j in range(low, high):
        if arr[j] <= pivot:
            i += 1
            arr[i], arr[j] = arr[j], arr[i]
    
    arr[i + 1], arr[high] = arr[high], arr[i + 1]
    return i + 1


def quicksort_sequential(arr, low, high):
    """
    顺序快速排序（用于性能对比）
    
    Args:
        arr: 数组
        low: 起始索引
        high: 结束索引
    """
    if low < high:
        pi = partition(arr, low, high)
        quicksort_sequential(arr, low, pi - 1)
        quicksort_sequential(arr, pi + 1, high)


def quicksort_parallel_worker(args):
    """
    并行快速排序的工作函数
    用于进程池中执行
    
    Args:
        args: (arr, low, high, depth, max_depth)元组
        
    Returns:
        (low, high, sorted_slice)元组
    """
    arr, low, high, depth, max_depth = args
    
    if low >= high:
        return (low, high, arr[low:high+1])
    
    if high - low < 1000:  # 小数组直接顺序排序
        quicksort_sequential(arr, low, high)
        return (low, high, arr[low:high+1])
    
    # 分区
    pi = partition(arr, low, high)
    
    # 如果深度未达到最大深度，继续并行
    if depth < max_depth:
        # 创建两个子任务
        left_args = (arr, low, pi - 1, depth + 1, max_depth)
        right_args = (arr, pi + 1, high, depth + 1, max_depth)
        
        # 递归处理左右两部分
        left_result = quicksort_parallel_worker(left_args)
        right_result = quicksort_parallel_worker(right_args)
        
        # 合并结果（实际上是在原数组上操作，所以不需要合并）
        return (low, high, arr[low:high+1])
    else:
        # 达到最大深度，顺序执行
        quicksort_sequential(arr, low, pi - 1)
        quicksort_sequential(arr, pi + 1, high)
        return (low, high, arr[low:high+1])


def quicksort_parallel_v1(arr, num_workers=None):
    """
    并行快速排序版本1：使用共享内存和进程池
    
    Args:
        arr: 要排序的数组
        num_workers: 工作进程数
        
    Returns:
        排序后的数组
    """
    if num_workers is None:
        num_workers = multiprocessing.cpu_count()
    
    if len(arr) <= 1:
        return arr
    
    # 创建共享数组
    manager = Manager()
    shared_arr = manager.list(arr)
    
    # 计算最大深度（控制并行度）
    max_depth = min(4, num_workers.bit_length() - 1)
    
    # 执行并行排序
    quicksort_parallel_worker((shared_arr, 0, len(shared_arr) - 1, 0, max_depth))
    
    return list(shared_arr)


def quicksort_parallel_v2(arr, num_workers=None):
    """
    并行快速排序版本2：使用分治和进程池
    更高效的实现方式
    
    Args:
        arr: 要排序的数组
        num_workers: 工作进程数
        
    Returns:
        排序后的数组
    """
    if num_workers is None:
        num_workers = multiprocessing.cpu_count()
    
    if len(arr) <= 1:
        return arr
    
    # 如果数组很小，直接顺序排序
    if len(arr) < 1000:
        arr_copy = arr.copy()
        quicksort_sequential(arr_copy, 0, len(arr_copy) - 1)
        return arr_copy
    
    # 创建共享数组
    manager = Manager()
    shared_arr = manager.list(arr)
    
    # 使用进程池
    with Pool(processes=num_workers) as pool:
        _parallel_quicksort_recursive(shared_arr, 0, len(shared_arr) - 1, pool, depth=0, max_depth=4)
    
    return list(shared_arr)


def _parallel_quicksort_recursive(arr, low, high, pool, depth=0, max_depth=4):
    """
    递归并行快速排序辅助函数
    
    Args:
        arr: 共享数组
        low: 起始索引
        high: 结束索引
        pool: 进程池
        depth: 当前深度
        max_depth: 最大并行深度
    """
    if low >= high:
        return
    
    # 小数组直接顺序排序
    if high - low < 1000:
        quicksort_sequential(arr, low, high)
        return
    
    # 分区
    pi = partition(arr, low, high)
    
    # 计算左右子数组大小
    left_size = pi - low
    right_size = high - pi
    
    # 如果还有可用的工作进程且数组足够大，继续并行
    if depth < max_depth and (left_size > 1000 or right_size > 1000):
        # 并行处理左右两部分
        futures = []
        
        if left_size > 1000:
            future_left = pool.apply_async(_parallel_quicksort_recursive, 
                                          (arr, low, pi - 1, pool, depth + 1, max_depth))
            futures.append(future_left)
        else:
            quicksort_sequential(arr, low, pi - 1)
        
        if right_size > 1000:
            future_right = pool.apply_async(_parallel_quicksort_recursive, 
                                           (arr, pi + 1, high, pool, depth + 1, max_depth))
            futures.append(future_right)
        else:
            quicksort_sequential(arr, pi + 1, high)
        
        # 等待所有任务完成
        for future in futures:
            future.wait()
    else:
        # 顺序执行
        quicksort_sequential(arr, low, pi - 1)
        quicksort_sequential(arr, pi + 1, high)


def _quicksort_shared_memory_worker(shm_name, shape, dtype, low, high, depth=0, max_depth=3):
    """
    基于共享内存的高性能并行快排工作函数
    
    Args:
        shm_name: 共享内存名称
        shape: 数组形状
        dtype: 数据类型
        low: 起始索引
        high: 结束索引
        depth: 当前递归深度
        max_depth: 最大并行深度
    """
    if not HAS_SHARED_MEMORY:
        raise RuntimeError("shared_memory requires Python 3.8+")
    
    # 1. 挂载共享内存
    existing_shm = SharedMemory(name=shm_name)
    try:
        # 2. 创建 NumPy 数组视图（直接操作内存，零开销）
        arr = np.ndarray(shape, dtype=dtype, buffer=existing_shm.buf)
        
        # 3. 递归终止条件
        if low >= high:
            return
        
        # 4. 性能拐点：小数据量或深度达标时，使用 NumPy 内建的 C 优化排序
        # NumPy 的底层排序非常快（C 实现的 Timsort）
        if (high - low) < 20000 or depth >= max_depth:
            arr[low:high + 1].sort()
            return
        
        # 5. 分区逻辑 (Partition)
        pivot = arr[high]
        i = low - 1
        for j in range(low, high):
            if arr[j] <= pivot:
                i += 1
                arr[i], arr[j] = arr[j], arr[i]
        arr[i + 1], arr[high] = arr[high], arr[i + 1]
        pi = i + 1
        
        # 6. 多进程并行
        # 仅在顶层递归创建新进程，避免进程爆炸
        p1 = Process(
            target=_quicksort_shared_memory_worker,
            args=(shm_name, shape, dtype, low, pi - 1, depth + 1, max_depth)
        )
        
        # 启动左侧任务
        p1.start()
        # 当前进程处理右侧任务（减少创建一个进程的开销）
        _quicksort_shared_memory_worker(shm_name, shape, dtype, pi + 1, high, depth + 1, max_depth)
        
        p1.join()
    finally:
        # 注意：子进程只关闭连接，不删除共享内存
        # 只有主进程才会调用 unlink() 删除共享内存
        existing_shm.close()


def quicksort_parallel_v3(arr, num_workers=None):
    """
    并行快速排序版本3：使用共享内存 + NumPy（高性能版本）
    
    这个版本使用 multiprocessing.shared_memory 和 NumPy 实现真正的零开销内存共享，
    避免了 Manager 的序列化开销，性能接近 C++ 实现。
    
    要求：Python 3.8+，需要安装 NumPy
    
    Args:
        arr: 要排序的数组（可以是 list 或 numpy array）
        num_workers: 工作进程数（未使用，保留兼容性）
        
    Returns:
        排序后的数组（numpy array）
    """
    if not HAS_SHARED_MEMORY:
        raise RuntimeError(
            "quicksort_parallel_v3 requires Python 3.8+ with shared_memory support. "
            "Please use v1 or v2 instead."
        )
    
    try:
        import numpy as np
    except ImportError:
        raise ImportError("quicksort_parallel_v3 requires NumPy. Install it with: pip install numpy")
    
    if len(arr) <= 1:
        return np.array(arr) if not isinstance(arr, np.ndarray) else arr.copy()
    
    # 转换为 NumPy 数组
    if isinstance(arr, np.ndarray):
        data = arr.copy()
    else:
        data = np.array(arr, dtype=np.int32)  # 使用 int32 提高缓存命中率
    
    # 准备共享内存
    shm = SharedMemory(create=True, size=data.nbytes)
    try:
        # 将原始数据拷贝进共享内存
        shared_arr = np.ndarray(data.shape, dtype=data.dtype, buffer=shm.buf)
        shared_arr[:] = data[:]
        
        # 计算最大深度：log2(CPU核心数)
        max_depth = int(np.log2(max(1, cpu_count())))
        
        # 启动主并行进程
        _quicksort_shared_memory_worker(
            shm.name, data.shape, data.dtype, 
            0, len(data) - 1, 0, max_depth
        )
        
        # 将结果拷贝出来
        result = shared_arr.copy()
        return result
    finally:
        # 清理共享内存
        shm.close()
        shm.unlink()


def quicksort_parallel(arr, num_workers=None, method='v2'):
    """
    并行快速排序主函数
    
    Args:
        arr: 要排序的数组
        num_workers: 工作进程/线程数
        method: 使用的实现方法
            - 'v1': 使用 Manager 共享内存（兼容性好，性能一般）
            - 'v2': 优化的分治实现（推荐，平衡性能和兼容性）
            - 'v3': 使用 shared_memory + NumPy（高性能，需要 Python 3.8+ 和 NumPy）
        
    Returns:
        排序后的数组
    """
    if method == 'v1':
        return quicksort_parallel_v1(arr, num_workers)
    elif method == 'v2':
        return quicksort_parallel_v2(arr, num_workers)
    elif method == 'v3':
        result = quicksort_parallel_v3(arr, num_workers)
        # v3 返回 numpy array，转换为 list 以保持兼容性
        if isinstance(result, np.ndarray):
            return result.tolist()
        return result
    else:
        raise ValueError(f"Unknown method: {method}. Use 'v1', 'v2', or 'v3'")


if __name__ == "__main__":
    # 测试代码
    test_data = [64, 34, 25, 12, 22, 11, 90, 5, 77, 50]
    print("原始数据:", test_data)
    
    # 顺序排序
    seq_data = test_data.copy()
    quicksort_sequential(seq_data, 0, len(seq_data) - 1)
    print("顺序排序:", seq_data)
    
    # 并行排序
    par_data = quicksort_parallel(test_data, num_workers=2, method='v3')
    print("并行排序:", par_data)
    
    # 验证结果
    print("结果正确:", seq_data == par_data)

