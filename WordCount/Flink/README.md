# Flink WordCount实现

使用Apache Flink实现的WordCount算法，支持批处理（DataSet API）和流处理（DataStream API）。

## 文件说明

- `wordcount_flink.py` - Flink WordCount主实现（使用PyFlink Table API和DataSet API）
- `wordcount_flink_java.py` - Flink Java API包装器（用于集群模式）
- `run_flink.py` - Flink作业运行脚本
- `benchmark_flink.py` - 性能测试脚本

## 安装要求

### 基本要求
- Python 3.7+
- Java 8 或 Java 11（Flink需要）

### PyFlink安装

```bash
# 安装PyFlink
pip install apache-flink

# 或者指定版本
pip install apache-flink==1.15.0
```

### Flink安装（可选，用于集群模式）

1. **下载Flink**
   ```bash
   wget https://downloads.apache.org/flink/flink-1.15.0/flink-1.15.0-bin-scala_2.12.tgz
   tar -xzf flink-1.15.0-bin-scala_2.12.tgz
   cd flink-1.15.0
   ```

2. **设置环境变量**
   ```bash
   export FLINK_HOME=/path/to/flink-1.15.0
   export PATH=$PATH:$FLINK_HOME/bin
   ```

3. **启动本地集群（可选）**
   ```bash
   $FLINK_HOME/bin/start-cluster.sh
   ```

## 使用方法

### 1. 本地模式（推荐用于测试）

本地模式使用PyFlink，无需启动Flink集群：

```bash
cd Flink

# 基本用法（Windows 必须使用 -X utf8）
python -X utf8 run_flink.py --input ../data/test_1M.txt --output results/flink_result.txt --local

# 指定并行度
python -X utf8 run_flink.py --input ../data/test_1M.txt --output results/flink_result.txt --local --parallelism 4

# 直接使用wordcount_flink.py
python -X utf8 wordcount_flink.py --input ../data/test_1M.txt --output results/flink_result.txt

# Windows 用户也可以使用 PowerShell 脚本
.\run_flink_utf8.ps1 --sizes 1K
```

### 2. 集群模式（需要Flink集群）

```bash
# 使用PyFlink（需要Flink集群支持Python）
python run_flink.py --input hdfs://namenode:9000/input/test_1M.txt \
                    --output hdfs://namenode:9000/output/wordcount \
                    --cluster --jobmanager localhost:8081

# 或使用flink命令直接提交
flink run -py wordcount_flink.py \
  --input hdfs://namenode:9000/input/test_1M.txt \
  --output hdfs://namenode:9000/output/wordcount
```

### 3. 性能测试（串行 vs 并行）

运行性能测试，对比 Flink 串行（并行度=1）和并行（并行度>1）的性能：

```bash
# Windows 必须使用 -X utf8
# 默认测试：并行度 1（串行）和 4（并行）
python -X utf8 benchmark_flink.py

# 指定测试数据大小
python -X utf8 benchmark_flink.py --sizes 1M 10M 100M

# 指定多个并行度进行对比（例如：1, 2, 4, 8）
python -X utf8 benchmark_flink.py --parallelism-values 1 2 4 8

# 同时指定数据大小和并行度
python -X utf8 benchmark_flink.py --sizes 10M 100M --parallelism-values 1 4 8

# 可选：包含 Python 原生顺序执行作为参考（不推荐，因为框架不同）
python -X utf8 benchmark_flink.py --include-sequential
```

**实验设计说明**：
- **串行基准**：Flink 并行度=1（单线程执行）
- **并行测试**：Flink 并行度>1（多线程并行执行）
- **加速比** = Flink(P=1)时间 / Flink(P=N)时间
- **优势**：统一使用 Flink 框架，排除框架差异的影响，纯粹观察并行带来的性能提升

**计时精度说明**：
- 使用**内部精确计时**，在 `execute_insert().wait()` 前后打点
- **排除 JVM 启动和环境初始化开销**，只测量实际的数据处理时间
- 这样可以更准确地反映并行度对计算性能的影响，而不是被启动开销掩盖

## API说明

### Table API（默认）

使用Flink Table API，更接近SQL风格：

```python
from wordcount_flink import wordcount_flink

wordcount_flink(
    input_path='../data/test_1M.txt',
    output_path='results/flink_result.txt',
    parallelism=4
)
```

### DataSet API

使用Flink DataSet API，更接近MapReduce风格：

```python
from wordcount_flink import wordcount_flink_simple

wordcount_flink_simple(
    input_path='../data/test_1M.txt',
    output_path='results/flink_result.txt',
    parallelism=4
)
```

## Flink vs Hadoop vs 自定义MapReduce

| 特性 | Flink | Hadoop | 自定义MapReduce |
|------|-------|--------|----------------|
| **批处理** | ✓ (DataSet API) | ✓ | ✓ |
| **流处理** | ✓ (DataStream API) | ✗ | ✗ |
| **内存计算** | ✓ | ✗ (磁盘I/O) | ✓ |
| **延迟** | 低 | 高 | 低（单机） |
| **扩展性** | 高（分布式） | 高（分布式） | 低（单机多核） |
| **易用性** | 高（SQL/API） | 中 | 高（Python） |
| **资源管理** | 内置 | YARN | 无 |

## 性能特点

1. **内存计算**: Flink主要在内存中执行计算，比Hadoop的磁盘I/O更快
2. **流水线执行**: Flink支持流水线执行，减少中间结果落盘
3. **低延迟**: 适合实时和近实时处理
4. **高吞吐**: 优化的执行引擎，支持高吞吐量批处理

## 注意事项

1. **PyFlink限制**: 
   - PyFlink主要用于批处理场景
   - 某些高级特性可能需要Java API

2. **内存使用**:
   - Flink是内存密集型框架
   - 大数据量时注意内存配置

3. **集群模式**:
   - 需要Flink集群已启动
   - 需要正确配置JobManager地址

4. **数据格式**:
   - 输入：文本文件，每行一条记录
   - 输出：TSV格式（word\tcount）

## 故障排查

### 问题1: 找不到flink命令
```bash
# 检查Flink是否安装
which flink

# 设置环境变量
export FLINK_HOME=/path/to/flink
export PATH=$PATH:$FLINK_HOME/bin
```

### 问题2: PyFlink导入错误
```bash
# 重新安装PyFlink
pip uninstall apache-flink
pip install apache-flink
```

### 问题3: Java版本不兼容
```bash
# 检查Java版本（需要Java 8或11）
java -version

# Flink 1.15需要Java 8或11
```

### 问题4: 内存不足
```bash
# 增加Flink TaskManager内存
export FLINK_TM_HEAP=2048m
```

## 扩展建议

- 添加流处理WordCount（使用DataStream API）
- 支持更多输入格式（JSON、CSV、Parquet等）
- 添加窗口操作（时间窗口、计数窗口）
- 集成Kafka作为数据源
- 添加状态管理（实时统计）

## 参考资源

- [Apache Flink官方文档](https://flink.apache.org/docs/)
- [PyFlink文档](https://nightlies.apache.org/flink/flink-docs-master/docs/dev/python/)
- [Flink WordCount示例](https://github.com/apache/flink/tree/master/flink-examples)

