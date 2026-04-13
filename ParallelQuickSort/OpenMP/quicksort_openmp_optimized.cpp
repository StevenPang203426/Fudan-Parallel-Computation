/*
 * 并行快速排序算法 - OpenMP版本（深度优化版）
 * 使用OpenMP实现多线程并行排序
 * 
 * 编译命令（推荐使用-O3优化）:
 *   Linux/macOS: g++ -fopenmp -O3 quicksort_openmp_optimized.cpp -o quicksort_openmp_optimized
 *   Windows:     g++ -fopenmp -O3 quicksort_openmp_optimized.cpp -o quicksort_openmp_optimized.exe
 * 
 * 运行命令:
 *   Linux/macOS: export OMP_NUM_THREADS=4 && ./quicksort_openmp_optimized <input_file>
 *   Windows PowerShell: $env:OMP_NUM_THREADS=4; .\quicksort_openmp_optimized.exe <input_file>
 * 
 * 优化特性:
 *   1. 三数取中（Median-of-Three）选择枢轴，避免最坏情况
 *   2. Hoare分区（双向扫描），减少交换次数
 *   3. OpenMP Task调度，支持任务窃取，处理负载不均衡
 *   4. 微秒精度计时
 *   5. 多次运行剔除极值后取平均，提高测量精度
 *   6. OpenMP线程池预热
 *   7. 动态阈值优化（根据数据量调整CUTOFF）
 */

#include <iostream>
#include <vector>
#include <algorithm>
#include <random>
#include <chrono>
#include <iomanip>
#include <omp.h>
#include <fstream>
#include <sstream>
#include <cmath>

// 三数取中优化：选择首、中、尾三个数的中值作为枢轴
void median_of_three(std::vector<int>& arr, int low, int high) {
    int mid = low + (high - low) / 2;
    
    // 确保 arr[low] <= arr[mid] <= arr[high]
    if (arr[mid] < arr[low]) {
        std::swap(arr[mid], arr[low]);
    }
    if (arr[high] < arr[low]) {
        std::swap(arr[high], arr[low]);
    }
    if (arr[high] < arr[mid]) {
        std::swap(arr[high], arr[mid]);
    }
    
    // 将中值（arr[mid]）移到末尾作为pivot
    std::swap(arr[mid], arr[high]);
}

// Hoare分区（双向扫描，交换次数更少）
int hoare_partition(std::vector<int>& arr, int low, int high) {
    // 使用三数取中优化选择pivot
    median_of_three(arr, low, high);
    int pivot = arr[high];
    
    int i = low - 1;
    int j = high + 1;
    
    while (true) {
        // 从左边找到第一个大于等于pivot的元素
        do {
            i++;
        } while (arr[i] < pivot);
        
        // 从右边找到第一个小于等于pivot的元素
        do {
            j--;
        } while (arr[j] > pivot);
        
        // 如果两个指针相遇，分区完成
        if (i >= j) {
            return j;
        }
        
        // 交换两个元素
        std::swap(arr[i], arr[j]);
    }
}

// 顺序快速排序（使用Hoare分区）
void quicksort_sequential(std::vector<int>& arr, int low, int high) {
    if (low < high) {
        int pi = hoare_partition(arr, low, high);
        quicksort_sequential(arr, low, pi);
        quicksort_sequential(arr, pi + 1, high);
    }
}

// 并行快速排序（使用OpenMP Task，支持任务窃取）
void quicksort_parallel(std::vector<int>& arr, int low, int high, int depth = 0) {
    if (low >= high) return;
    
    // 动态阈值：根据数据量调整CUTOFF
    // 对于大数据量，可以适当增大阈值以减少任务创建开销
    int CUTOFF = 1000;
    if (arr.size() > 1000000) {
        CUTOFF = 5000;  // 大数据量时增大阈值
    }
    
    if (high - low < CUTOFF) {
        quicksort_sequential(arr, low, high);
        return;
    }
    
    int pi = hoare_partition(arr, low, high);
    
    // 控制并行深度，避免创建过多任务
    const int MAX_DEPTH = 4;
    
    if (depth < MAX_DEPTH) {
        // 使用OpenMP Task，支持任务窃取，能更好地处理负载不均衡
        #pragma omp task shared(arr) firstprivate(low, pi, depth)
        {
            quicksort_parallel(arr, low, pi, depth + 1);
        }
        
        #pragma omp task shared(arr) firstprivate(pi, high, depth)
        {
            quicksort_parallel(arr, pi + 1, high, depth + 1);
        }
        
        // 等待所有任务完成
        #pragma omp taskwait
    } else {
        // 达到最大深度，顺序执行
        quicksort_sequential(arr, low, pi);
        quicksort_sequential(arr, pi + 1, high);
    }
}

// 从文件读取数据
std::vector<int> read_data_from_file(const std::string& filename) {
    std::vector<int> data;
    std::ifstream file(filename);
    int value;
    
    while (file >> value) {
        data.push_back(value);
    }
    
    return data;
}

// 保存数据到文件
void save_data_to_file(const std::vector<int>& data, const std::string& filename) {
    std::ofstream file(filename);
    for (int value : data) {
        file << value << " ";
    }
}

// 验证数组是否已排序
bool is_sorted(const std::vector<int>& arr) {
    for (size_t i = 1; i < arr.size(); i++) {
        if (arr[i] < arr[i-1]) {
            return false;
        }
    }
    return true;
}

// 计算统计量：剔除极值后取平均
struct TimingStats {
    double mean;
    double min;
    double max;
    double std_dev;
};

TimingStats calculate_stats(const std::vector<long long>& times, int trim_count = 2) {
    TimingStats stats;
    
    if (times.empty()) {
        stats.mean = stats.min = stats.max = stats.std_dev = 0;
        return stats;
    }
    
    // 复制并排序
    std::vector<long long> sorted_times = times;
    std::sort(sorted_times.begin(), sorted_times.end());
    
    // 剔除最高和最低的trim_count个值
    int start = trim_count;
    int end = sorted_times.size() - trim_count;
    
    if (end <= start) {
        // 如果剔除后没有剩余值，使用所有值
        start = 0;
        end = sorted_times.size();
    }
    
    // 计算平均值
    long long sum = 0;
    for (int i = start; i < end; i++) {
        sum += sorted_times[i];
    }
    stats.mean = sum / (double)(end - start);
    
    // 计算最小值和最大值（剔除极值后的）
    stats.min = sorted_times[start];
    stats.max = sorted_times[end - 1];
    
    // 计算标准差
    double variance = 0;
    for (int i = start; i < end; i++) {
        double diff = sorted_times[i] - stats.mean;
        variance += diff * diff;
    }
    stats.std_dev = std::sqrt(variance / (end - start));
    
    return stats;
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cout << "使用方法: " << argv[0] << " <输入文件> [输出文件]" << std::endl;
        std::cout << "示例: " << argv[0] << " ../data/test_10K.txt" << std::endl;
        return 1;
    }
    
    std::string input_file = argv[1];
    std::string output_file = (argc >= 3) ? argv[2] : "";
    
    // 读取数据
    std::cout << "读取数据: " << input_file << std::endl;
    std::vector<int> data = read_data_from_file(input_file);
    std::cout << "数据量: " << data.size() << " 个元素" << std::endl;
    
    if (data.empty()) {
        std::cerr << "错误: 文件为空或读取失败" << std::endl;
        return 1;
    }
    
    // 获取线程数
    int num_threads = omp_get_max_threads();
    std::cout << "使用线程数: " << num_threads << std::endl;
    
    // OpenMP线程池预热（避免首次并行调用的初始化开销）
    std::cout << "预热OpenMP线程池..." << std::endl;
    #pragma omp parallel
    {
        #pragma omp single
        {
            int dummy = omp_get_thread_num(); // 激活线程池
        }
    }
    
    using namespace std::chrono;
    const int NUM_RUNS = 10; // 运行次数
    const int TRIM_COUNT = 2; // 剔除极值数量
    
    // 测试顺序排序（多次运行，剔除极值后取平均）
    std::cout << "\n测试顺序排序（运行" << NUM_RUNS << "次，剔除" << TRIM_COUNT << "个极值后取平均）..." << std::endl;
    std::vector<long long> seq_times;
    seq_times.reserve(NUM_RUNS);
    
    for (int run = 0; run < NUM_RUNS; run++) {
        std::vector<int> seq_data = data; // 重置数据
        auto start = high_resolution_clock::now();
        quicksort_sequential(seq_data, 0, seq_data.size() - 1);
        auto end = high_resolution_clock::now();
        auto duration_us = duration_cast<microseconds>(end - start).count();
        seq_times.push_back(duration_us);
    }
    
    TimingStats seq_stats = calculate_stats(seq_times, TRIM_COUNT);
    std::cout << "顺序排序统计:" << std::endl;
    std::cout << "  平均时间: " << std::fixed << std::setprecision(2) 
              << seq_stats.mean / 1000.0 << " ms (" << (long long)seq_stats.mean << " us)" << std::endl;
    std::cout << "  最小时间: " << seq_stats.min / 1000.0 << " ms (" << seq_stats.min << " us)" << std::endl;
    std::cout << "  最大时间: " << seq_stats.max / 1000.0 << " ms (" << seq_stats.max << " us)" << std::endl;
    std::cout << "  标准差: " << seq_stats.std_dev / 1000.0 << " ms (" << (long long)seq_stats.std_dev << " us)" << std::endl;
    
    // 测试并行排序（多次运行，剔除极值后取平均）
    std::cout << "\n测试并行排序（运行" << NUM_RUNS << "次，剔除" << TRIM_COUNT << "个极值后取平均）..." << std::endl;
    std::vector<long long> par_times;
    par_times.reserve(NUM_RUNS);
    std::vector<int> par_data_final;
    
    for (int run = 0; run < NUM_RUNS; run++) {
        std::vector<int> par_data = data; // 重置数据
        auto start = high_resolution_clock::now();
        
        // 使用OpenMP Task需要在parallel区域内用single启动
        #pragma omp parallel
        {
            #pragma omp single
            {
                quicksort_parallel(par_data, 0, par_data.size() - 1, 0);
            }
        }
        
        auto end = high_resolution_clock::now();
        auto duration_us = duration_cast<microseconds>(end - start).count();
        par_times.push_back(duration_us);
        
        // 保存最后一次运行的结果用于验证
        if (run == NUM_RUNS - 1) {
            par_data_final = par_data;
        }
    }
    
    TimingStats par_stats = calculate_stats(par_times, TRIM_COUNT);
    std::cout << "并行排序统计:" << std::endl;
    std::cout << "  平均时间: " << std::fixed << std::setprecision(2) 
              << par_stats.mean / 1000.0 << " ms (" << (long long)par_stats.mean << " us)" << std::endl;
    std::cout << "  最小时间: " << par_stats.min / 1000.0 << " ms (" << par_stats.min << " us)" << std::endl;
    std::cout << "  最大时间: " << par_stats.max / 1000.0 << " ms (" << par_stats.max << " us)" << std::endl;
    std::cout << "  标准差: " << par_stats.std_dev / 1000.0 << " ms (" << (long long)par_stats.std_dev << " us)" << std::endl;
    
    // 验证结果
    bool sorted = is_sorted(par_data_final);
    std::cout << "\n结果验证:" << std::endl;
    std::cout << "  排序正确: " << (sorted ? "是" : "否") << std::endl;
    
    // 计算加速比
    if (par_stats.mean > 0) {
        double speedup = seq_stats.mean / par_stats.mean;
        std::cout << "\n性能分析:" << std::endl;
        std::cout << "  加速比: " << std::fixed << std::setprecision(4) << speedup << "x" << std::endl;
        if (speedup > 1.0) {
            std::cout << "  并行比顺序快 " << std::setprecision(2) << speedup << " 倍" << std::endl;
        } else if (speedup < 1.0) {
            std::cout << "  顺序比并行快 " << std::setprecision(2) << (1.0 / speedup) << " 倍" << std::endl;
            std::cout << "  (可能原因: 数据量较小，并行开销大于收益)" << std::endl;
        }
        
        // 效率分析
        double efficiency = speedup / num_threads * 100.0;
        std::cout << "  并行效率: " << std::setprecision(2) << efficiency << "%" << std::endl;
    }
    
    // 保存结果
    if (!output_file.empty()) {
        save_data_to_file(par_data_final, output_file);
        std::cout << "\n结果已保存到: " << output_file << std::endl;
    }
    
    return 0;
}

