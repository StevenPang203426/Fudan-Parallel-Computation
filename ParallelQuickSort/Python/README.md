# Python并行快速排序

使用Python的multiprocessing实现并行快速排序算法。

## 文件说明

- `parallel_quicksort.py` - 并行快速排序实现（v1, v2, v3三个版本）
- `benchmark.py` - 性能测试脚本
- `generate_data.py` - 测试数据生成脚本
- `requirements.txt` - 项目依赖

## 安装依赖

```bash
cd Python
pip install -r requirements.txt
```

## 使用方法

### 生成测试数据

```bash
cd Python
python generate_data.py
```

### 运行性能测试

```bash
cd Python
python benchmark.py
```

### 单独使用

```python
from parallel_quicksort import quicksort_parallel

data = [64, 34, 25, 12, 22, 11, 90, 5, 77, 50]

# 使用v2方法（推荐）
sorted_data = quicksort_parallel(data, num_workers=4, method='v2')

# 使用v3方法（高性能，需要Python 3.8+和NumPy）
sorted_data = quicksort_parallel(data, method='v3')
```

## 版本说明

- **v1**: 使用 Manager 共享内存，兼容性好但性能一般
- **v2**: 优化的分治实现，推荐使用，平衡性能和兼容性
- **v3**: 使用 `shared_memory` + NumPy（高性能版本）
  - 要求：Python 3.8+ 和 NumPy
  - 特点：零开销内存共享，底层使用 NumPy 的 C 优化排序
  - 性能：接近 C++ 实现，适合大数据量（1M+）








