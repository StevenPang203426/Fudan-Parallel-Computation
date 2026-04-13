param(
    [string]$InputFile = "../data/test_10K.txt",
    [int]$Threads = 4
)

# 1. 检查可执行文件
if (-not (Test-Path "quicksort_openmp.exe")) {
    Write-Host "错误: 未找到 quicksort_openmp.exe" -ForegroundColor Red
    Write-Host "请先编译: g++ -fopenmp -O3 quicksort_openmp.cpp -o quicksort_openmp.exe" -ForegroundColor Yellow
    exit 1
}

# 2. 检查输入文件
if (-not (Test-Path $InputFile)) {
    Write-Host "错误: 输入文件不存在: $InputFile" -ForegroundColor Red
    Write-Host "请先运行: cd ..; python Python/generate_data.py" -ForegroundColor Yellow
    exit 1
}

# 3. 设置环境并执行
$env:OMP_NUM_THREADS = $Threads

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "运行OpenMP并行快速排序" -ForegroundColor Cyan
Write-Host "输入文件: $InputFile | 线程数: $Threads"
Write-Host "============================================================" -ForegroundColor Cyan

& .\quicksort_openmp.exe $InputFile

# 4. 检查结果
if ($LASTEXITCODE -eq 0) {
    Write-Host "`n执行成功！" -ForegroundColor Green
}
else {
    Write-Host "`n执行失败，退出代码: $LASTEXITCODE" -ForegroundColor Red
    exit $LASTEXITCODE
}

