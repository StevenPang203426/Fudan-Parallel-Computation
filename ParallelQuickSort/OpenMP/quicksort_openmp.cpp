/*
 * 并行快速排序算法 - OpenMP版本（优化版）
 * 使用OpenMP实现多线程并行排序
 * 
 * 编译命令（推荐使用-O3优化）:
 *   Linux/macOS: g++ -fopenmp -O3 quicksort_openmp.cpp -o quicksort_openmp
 *   Windows:     g++ -fopenmp -O3 quicksort_openmp.cpp -o quicksort_openmp.exe
 * 
 * 运行命令:
 *   Linux/macOS: export OMP_NUM_THREADS=4 && ./quicksort_openmp <input_file>
 *   Windows PowerShell: $env:OMP_NUM_THREADS=4; .\quicksort_openmp.exe <input_file>
 *   Windows CMD: set OMP_NUM_THREADS=4 && quicksort_openmp.exe <input_file>
 * 
 * 优化特性:
 *   - 三数取中（Median-of-Three）选择枢轴，避免最坏情况
 *   - 使用微秒精度计时
 *   - OpenMP线程池预热
 *   - 使用sections并行（可靠）
 *   - 多次运行剔除极值后取平均，提高测量精度
 *   - 阈值优化（小数组顺序排序）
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

// 分区函数（Lomuto分区，使用三数取中优化）
int partition(std::vector<int>& arr, int low, int high) {
    // 使用三数取中优化选择pivot
    median_of_three(arr, low, high);
    int pivot = arr[high];
    int i = low - 1;
    
    for (int j = low; j < high; j++) {
        if (arr[j] <= pivot) {
            i++;
            std::swap(arr[i], arr[j]);
        }
    }
    std::swap(arr[i + 1], arr[high]);
    return i + 1;
}

// 顺序快速排序
void quicksort_sequential(std::vector<int>& arr, int low, int high) {
    if (low < high) {
        int pi = partition(arr, low, high);
        quicksort_sequential(arr, low, pi - 1);
        quicksort_sequential(arr, pi + 1, high);
    }
}

// 并行快速排序（使用OpenMP sections，更可靠）
void quicksort_parallel(std::vector<int>& arr, int low, int high, int depth = 0) {
    if (low >= high) return;
    
    // 阈值：小于1000个元素时使用顺序排序，避免任务过碎
    const int CUTOFF = 1000;
    if (high - low < CUTOFF) {
        quicksort_sequential(arr, low, high);
        return;
    }
    
    int pi = partition(arr, low, high);
    
    // 控制并行深度，避免创建过多线程
    const int MAX_DEPTH = 4;
    
    if (depth < MAX_DEPTH) {
        // 使用sections并行，比tasks更简单可靠
        #pragma omp parallel sections
        {
            #pragma omp section
            {
                quicksort_parallel(arr, low, pi - 1, depth + 1);
            }
            #pragma omp section
            {
                quicksort_parallel(arr, pi + 1, high, depth + 1);
            }
        }
    } else {
        // 达到最大深度，顺序执行
        quicksort_sequential(arr, low, pi - 1);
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
    const int NUM_RUNS = 20; // 运行次数，取平均值
    
    // 测试顺序排序（多次运行，剔除极值后取平均）
    std::cout << "\n测试顺序排序（运行" << NUM_RUNS << "次，剔除2个极值后取平均）..." << std::endl;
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
    
    // 排序并剔除最高和最低的2个值
    std::sort(seq_times.begin(), seq_times.end());
    long long total_seq_us = 0;
    for (int i = 2; i < NUM_RUNS - 2; i++) {
        total_seq_us += seq_times[i];
    }
    
    double avg_seq_us = total_seq_us / (double)(NUM_RUNS - 4);
    double avg_seq_ms = avg_seq_us / 1000.0;
    std::cout << "顺序排序平均时间: " << avg_seq_ms << " ms (" << (long long)avg_seq_us << " us)" << std::endl;
    
    // 测试并行排序（多次运行，剔除极值后取平均）
    std::cout << "\n测试并行排序（运行" << NUM_RUNS << "次，剔除2个极值后取平均）..." << std::endl;
    std::vector<long long> par_times;
    par_times.reserve(NUM_RUNS);
    std::vector<int> par_data_final;
    
    for (int run = 0; run < NUM_RUNS; run++) {
        std::vector<int> par_data = data; // 重置数据
        auto start = high_resolution_clock::now();
        
        // 直接调用并行排序（使用sections不需要single）
        quicksort_parallel(par_data, 0, par_data.size() - 1);
        
        auto end = high_resolution_clock::now();
        auto duration_us = duration_cast<microseconds>(end - start).count();
        par_times.push_back(duration_us);
        
        // 保存最后一次运行的结果用于验证
        if (run == NUM_RUNS - 1) {
            par_data_final = par_data;
        }
    }
    
    // 排序并剔除最高和最低的2个值
    std::sort(par_times.begin(), par_times.end());
    long long total_par_us = 0;
    for (int i = 2; i < NUM_RUNS - 2; i++) {
        total_par_us += par_times[i];
    }
    
    double avg_par_us = total_par_us / (double)(NUM_RUNS - 4);
    double avg_par_ms = avg_par_us / 1000.0;
    std::cout << "并行排序平均时间: " << avg_par_ms << " ms (" << (long long)avg_par_us << " us)" << std::endl;
    
    // 验证结果
    bool sorted = is_sorted(par_data_final);
    std::cout << "\n结果验证:" << std::endl;
    std::cout << "  排序正确: " << (sorted ? "是" : "否") << std::endl;
    
    // 计算加速比
    if (avg_par_us > 0) {
        double speedup = avg_seq_us / avg_par_us;
        std::cout << "\n性能分析:" << std::endl;
        std::cout << "  加速比: " << std::fixed << std::setprecision(4) << speedup << "x" << std::endl;
        if (speedup > 1.0) {
            std::cout << "  并行比顺序快 " << std::setprecision(2) << speedup << " 倍" << std::endl;
        } else if (speedup < 1.0) {
            std::cout << "  顺序比并行快 " << std::setprecision(2) << (1.0 / speedup) << " 倍" << std::endl;
            std::cout << "  (可能原因: 数据量较小，并行开销大于收益)" << std::endl;
        }
    }
    
    // 保存结果
    if (!output_file.empty()) {
        save_data_to_file(par_data_final, output_file);
        std::cout << "结果已保存到: " << output_file << std::endl;
    }
    
    return 0;
}

