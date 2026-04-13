# 并行快速排序算法实现

使用多线程/多进程实现的并行快速排序算法，支持测试不同数据量和线程数下的性能。

## 项目结构

```
ParallelQuickSort/
├── Python/                    # Python实现版本
│   ├── parallel_quicksort.py  # 并行快速排序实现（v1, v2, v3三个版本）
│   ├── benchmark.py           # 性能测试脚本
│   ├── generate_data.py       # 测试数据生成脚本
│   ├── requirements.txt        # Python依赖
│   └── README.md              # Python版本说明
├── OpenMP/                    # OpenMP C++实现版本
│   ├── quicksort_openmp.cpp   # OpenMP并行快速排序实现
│   ├── run_openmp.ps1        # Windows PowerShell运行脚本
│   ├── benchmark_openmp.sh    # Linux/macOS性能测试脚本
│   └── README.md              # OpenMP版本说明
├── data/                      # 测试数据目录（共享）
│   ├── test_1K.txt
│   ├── test_5K.txt
│   ├── test_10K.txt
│   └── test_100K.txt
└── README.md                  # 项目主说明文档
```

## 功能特点

1. **多种实现方式**：
   - Python + multiprocessing（多进程，v1, v2, v3三个版本）
   - C++ + OpenMP（高性能版本）

2. **完整的性能测试**：
   - 测试不同数据量（1K、5K、10K、100K、1M、10M）
   - 测试不同线程/进程数
   - 计算加速比
   - 验证结果正确性

3. **不依赖库函数**：
   - 完全自主实现的快速排序算法
   - 不调用任何现成的并行排序接口

## 快速开始

### 1. 生成测试数据

```bash
cd Python
python generate_data.py
```

这将在项目根目录的`data/`目录下生成测试文件。

### 2. Python版本

#### 安装依赖

```bash
cd Python
pip install -r requirements.txt
```

#### 运行性能测试

```bash
cd Python
python benchmark.py
```

#### 单独使用

```python
from parallel_quicksort import quicksort_parallel

data = [64, 34, 25, 12, 22, 11, 90, 5, 77, 50]

# 使用v2方法（推荐）
sorted_data = quicksort_parallel(data, num_workers=4, method='v2')

# 使用v3方法（高性能，需要Python 3.8+和NumPy）
sorted_data = quicksort_parallel(data, method='v3')
```

详细说明请参考 [Python/README.md](Python/README.md)

### 3. OpenMP版本（C++）

#### 编译

**Linux/macOS:**
```bash
cd OpenMP
g++ -fopenmp -O3 quicksort_openmp.cpp -o quicksort_openmp
```

**Windows (MinGW/MSYS2):**
```bash
cd OpenMP
g++ -fopenmp -O3 quicksort_openmp.cpp -o quicksort_openmp.exe
```

#### 运行

**Linux/macOS:**
```bash
cd OpenMP
export OMP_NUM_THREADS=4
./quicksort_openmp ../data/test_10K.txt
```

**Windows PowerShell:**
```powershell
cd OpenMP
.\run_openmp.ps1 ../data/test_10K.txt 4
```

详细说明请参考 [OpenMP/README.md](OpenMP/README.md)

## Python版本说明

### v1, v2, v3 三个版本

- **v1**: 使用 Manager 共享内存，兼容性好但性能一般
- **v2**: 优化的分治实现，推荐使用，平衡性能和兼容性
- **v3**: 使用 `shared_memory` + NumPy（**高性能版本**）
  - 要求：Python 3.8+ 和 NumPy
  - 特点：零开销内存共享，底层使用 NumPy 的 C 优化排序
  - 性能：接近 C++ 实现，适合大数据量（1M+）

## 性能测试结果

性能测试会显示：
- **顺序执行时间**: 单线程顺序排序的时间
- **并行执行时间**: 多线程/多进程并行排序的时间
- **加速比**: 顺序时间 / 并行时间

### 影响加速比的因素

1. **数据量**：数据量越大，并行优势越明显
2. **线程/进程数**：不是越多越好，受CPU核心数限制
3. **数据分布**：已排序或逆序数据可能影响性能
4. **系统负载**：其他进程会占用CPU资源

### 预期结果

- **小数据量（1K-5K）**：并行开销可能大于收益，加速比接近或小于1
- **中等数据量（10K-100K）**：开始显示并行优势，加速比1.5-3x
- **大数据量（1M+）**：并行优势明显，加速比可达3-8x（取决于CPU核心数）

### 性能测试优化

本版本包含以下优化：

1. **微秒精度计时**：使用`microseconds`而非`milliseconds`，可观察更细微的性能差异
2. **多次运行取平均**：运行5次取平均值，减少系统波动影响
3. **OpenMP线程池预热**：首次并行调用前预热线程池，避免初始化开销
4. **阈值优化**：小数组（<1000）自动使用顺序排序，避免任务过碎

**建议测试数据量**：
- 观察并行效果：至少使用 **1M**（100万）数据
- 最佳测试：使用 **10M**（1000万）数据

## 注意事项

1. **Python GIL限制**：
   - Python的threading受全局解释器锁（GIL）限制
   - 对于CPU密集型任务，multiprocessing比threading更有效

2. **进程开销**：
   - 创建进程有开销，小数据量可能不如顺序排序快
   - 需要根据数据量选择合适的并行策略

3. **内存使用**：
   - 并行版本可能使用更多内存（多个进程/线程）
   - 大数据量时注意内存限制

4. **结果稳定性**：
   - 快速排序不是稳定排序，相同元素的顺序可能改变
   - 这可能导致并行版本和顺序版本的结果不完全相同（但都是正确的）

## 扩展建议

- 实现其他并行排序算法（归并排序、堆排序等）
- 添加更多性能指标（内存使用、缓存命中率等）
- 支持更大数据量（1M、10M等）
- 实现分布式版本（多机并行）
- 添加可视化性能报告

## 许可证

本项目仅供学习和研究使用。
