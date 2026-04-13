
# 强制设置 PowerShell 运行环境为 UTF-8 编码
$OutputEncoding = [Console]::InputEncoding = [Console]::OutputEncoding = [System.Text.Encoding]::UTF8

# 如果你的 C++ 程序在 Windows 下输出的是 GBK 编码（默认情况），
# 也可以尝试将上面一行改为 GBK 兼容模式：
# [Console]::OutputEncoding = [System.Text.Encoding]::GetEncoding("GB2312")
# OpenMP版本快速排序性能测试脚本 (Windows PowerShell)

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "OpenMP并行快速排序性能测试" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# 1. 检查并编译
if (-not (Test-Path "quicksort_openmp_optimized.exe")) {
    Write-Host "编译OpenMP版本..." -ForegroundColor Yellow
    # 推荐使用 -O3 优化以获得最佳并行表现
    g++ -fopenmp -O3 quicksort_openmp_optimized.cpp -o quicksort_openmp_optimized.exe
    if ($LASTEXITCODE -ne 0) {
        Write-Host "错误: 编译失败" -ForegroundColor Red
        Write-Host "请确保已安装g++编译器并支持OpenMP" -ForegroundColor Yellow
        exit 1
    }
    Write-Host "编译完成" -ForegroundColor Green
}

# 2. 测试配置
$testFiles = @(
    "../data/test_1K.txt",
    "../data/test_5K.txt",
    "../data/test_10K.txt",
    "../data/test_100K.txt",
    "../data/test_10M.txt"
)

$threadCounts = @(1, 2, 4, 8)

# 获取逻辑核心数
$cpuCores = (Get-WmiObject Win32_Processor).NumberOfLogicalProcessors
if ($null -eq $cpuCores) { $cpuCores = $env:NUMBER_OF_PROCESSORS} # 备选方案

Write-Host ""
Write-Host "CPU逻辑核心数: $cpuCores" -ForegroundColor Cyan
Write-Host ""

# 3. 检查文件
$missingFiles = @()
foreach ($file in $testFiles) {
    if (-not (Test-Path $file)) {
        $missingFiles += $file
    }
}

if ($missingFiles.Count -gt 0) {
    Write-Host "警告: 部分测试文件不存在" -ForegroundColor Yellow
    foreach ($file in $missingFiles) {
        Write-Host "  - $file" -ForegroundColor Yellow
    }
    Write-Host "请确保路径正确或已生成数据。" -ForegroundColor Yellow
    Write-Host ""
}

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "开始性能测试" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host ""

# 4. 执行测试
foreach ($file in $testFiles) {
    if (-not (Test-Path $file)) { continue }
    
    # 获取文件名（不含路径）
    $fileName = Split-Path $file -Leaf
    Write-Host "测试文件: $fileName" -ForegroundColor White
    
    foreach ($threads in $threadCounts) {
        # 如果线程数远超核心数，测试意义不大，但通常允许运行
        Write-Host "  [线程数: $threads]" -ForegroundColor Cyan
        
        # 设置临时环境变量
        $env:OMP_NUM_THREADS = $threads
        
        # 运行程序并捕获输出
        $output = & .\quicksort_openmp_optimized.exe $file 2>&1
        
        if ($LASTEXITCODE -eq 0) {
            Write-Host "    ✓ 完成" -ForegroundColor Green
            # 这里的匹配模式需与你 C++ 代码中的 printf/cout 保持一致
            $output | Select-String -Pattern "时间|ms|us|加速比" | ForEach-Object {
                Write-Host "    $($_.ToString().Trim())" -ForegroundColor Gray
            }
        } else {
            Write-Host "    ✗ 运行失败" -ForegroundColor Red
        }
        Write-Host ""
    }
}

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "性能测试全部结束" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan