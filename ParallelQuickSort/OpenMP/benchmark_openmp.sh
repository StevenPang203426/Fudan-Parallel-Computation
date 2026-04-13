#!/bin/bash
# OpenMP版本快速排序性能测试脚本

echo "============================================================"
echo "OpenMP并行快速排序性能测试"
echo "============================================================"

# 检查是否已编译
if [ ! -f "quicksort_openmp" ]; then
    echo "编译OpenMP版本..."
    g++ -fopenmp -O3 quicksort_openmp.cpp -o quicksort_openmp
    if [ $? -ne 0 ]; then
        echo "错误: 编译失败"
        exit 1
    fi
    echo "编译完成"
fi

# 测试文件列表（相对于OpenMP目录）
test_files=(
    "../data/test_1K.txt"
    "../data/test_5K.txt"
    "../data/test_10K.txt"
    "../data/test_100K.txt"
)

# 线程数列表
thread_counts=(1 2 4 8)

echo ""
echo "CPU核心数: $(nproc)"
echo ""

# 检查测试文件是否存在
for file in "${test_files[@]}"; do
    if [ ! -f "$file" ]; then
        echo "警告: 测试文件不存在: $file"
        echo "请先运行: cd ..; python Python/generate_data.py 生成测试数据"
    fi
done

echo "============================================================"
echo "开始性能测试"
echo "============================================================"
echo ""

# 测试每个文件
for file in "${test_files[@]}"; do
    if [ ! -f "$file" ]; then
        continue
    fi
    
    echo "测试文件: $file"
    echo "数据量: $(wc -w < $file) 个元素"
    echo ""
    
    # 测试不同线程数
    for threads in "${thread_counts[@]}"; do
        export OMP_NUM_THREADS=$threads
        echo "  线程数: $threads"
        ./quicksort_openmp "$file" > /dev/null 2>&1
        if [ $? -eq 0 ]; then
            echo "    ✓ 测试完成"
        else
            echo "    ✗ 测试失败"
        fi
    done
    
    echo ""
done

echo "============================================================"
echo "性能测试完成"
echo "============================================================"

