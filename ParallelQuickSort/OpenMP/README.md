# OpenMP并行快速排序

使用C++和OpenMP实现的高性能并行快速排序算法。

## 文件说明

- `quicksort_openmp.cpp` - OpenMP并行快速排序实现（基础优化版）
  - 三数取中（Median-of-Three）选择枢轴
  - 使用sections并行（稳定可靠）
  - 剔除极值后取平均
  
- `quicksort_openmp_optimized.cpp` - OpenMP并行快速排序实现（深度优化版）
  - 三数取中（Median-of-Three）选择枢轴
  - Hoare分区（双向扫描，交换次数更少）
  - OpenMP Task调度（支持任务窃取，处理负载不均衡）
  - 动态阈值优化
  - 详细的统计信息（均值、最值、标准差）
  - 并行效率分析

- `run_openmp.ps1` - Windows PowerShell运行脚本
- `benchmark_openmp.sh` - Linux/macOS性能测试脚本
- `benchmark_openmp.ps1` - Windows性能测试脚本

## 编译

### 基础版本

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

### 深度优化版本

**Linux/macOS:**
```bash
cd OpenMP
g++ -fopenmp -O3 quicksort_openmp_optimized.cpp -o quicksort_openmp_optimized
```

**Windows (MinGW/MSYS2):**
```bash
cd OpenMP
g++ -fopenmp -O3 quicksort_openmp_optimized.cpp -o quicksort_openmp_optimized.exe
```

## 运行

### 基础版本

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

### 深度优化版本

**Linux/macOS:**
```bash
cd OpenMP
export OMP_NUM_THREADS=4
./quicksort_openmp_optimized ../data/test_10K.txt
```

**Windows PowerShell:**
```powershell
cd OpenMP
$env:OMP_NUM_THREADS = 4
.\quicksort_openmp_optimized.exe ../data/test_10K.txt
```

## 优化特性对比

| 特性 | 基础版本 | 深度优化版本 |
|------|---------|-------------|
| 三数取中 | ✓ | ✓ |
| Hoare分区 | ✗ | ✓ |
| OpenMP Task | ✗ | ✓ |
| Sections并行 | ✓ | ✗ |
| 动态阈值 | ✗ | ✓ |
| 统计信息 | 基础 | 详细（均值/最值/标准差） |
| 并行效率分析 | ✗ | ✓ |

## 性能建议

- **小数据量（<100K）**：两个版本性能相近，基础版本更稳定
- **中等数据量（100K-1M）**：深度优化版本开始显示优势
- **大数据量（>1M）**：深度优化版本性能显著优于基础版本，特别是负载不均衡时

## 注意事项

1. **Hoare分区**：分区后pivot位置不同，递归边界需要调整（`[low, pi]` 和 `[pi+1, high]`）
2. **OpenMP Task**：需要在`parallel`区域内用`single`启动第一个任务
3. **数据分布**：对于近乎有序的数据，三数取中能显著提升性能
4. **线程数**：建议设置为CPU核心数，过多线程可能导致性能下降

