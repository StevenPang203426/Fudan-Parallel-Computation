# WordCount MapReduce 实现

使用Python实现的MapReduce编程模型，用于统计文本中单词的出现频率。

本项目提供三种实现方式：
1. **自定义MapReduce框架**：使用Python的`multiprocessing`实现（无需Hadoop）
2. **Hadoop Streaming**：使用Hadoop框架的Streaming API实现
3. **Apache Flink**：使用Flink框架实现（支持批处理和流处理）

## 项目结构

```
WordCount/
├── CustomMapReduce/          # 自定义MapReduce框架实现
│   ├── mapreduce.py          # MapReduce框架核心实现
│   ├── wordcount.py          # WordCount算法实现
│   ├── benchmark.py          # 性能测试脚本
│   └── README.md            # 子项目说明文档
├── HadoopStreaming/          # Hadoop Streaming实现
│   ├── mapper.py            # Mapper函数
│   ├── reducer.py           # Reducer函数
│   ├── run_hadoop.py        # Hadoop作业运行脚本（Python）
│   ├── run_hadoop.sh        # Hadoop作业运行脚本（Bash）
│   ├── benchmark_hadoop.py  # Hadoop性能测试脚本
│   ├── test_hadoop_streaming.py  # 测试mapper和reducer逻辑
│   ├── test_local.py        # 本地完整WordCount测试
│   └── README.md           # 子项目说明文档
├── Flink/                    # Apache Flink实现
│   ├── wordcount_flink.py   # Flink WordCount主实现
│   ├── wordcount_flink_java.py  # Flink Java API包装器
│   ├── run_flink.py         # Flink作业运行脚本
│   ├── benchmark_flink.py  # Flink性能测试脚本
│   └── README.md           # 子项目说明文档
├── data/                    # 测试数据目录
├── generate_data.py         # 测试数据生成脚本（共享）
├── requirements.txt         # 项目依赖
└── README.md               # 项目说明文档
```

## 功能特点

1. **三种实现方式**：
   - 自定义MapReduce框架（使用multiprocessing，无需Hadoop）
   - Hadoop Streaming实现（使用Hadoop框架）
   - Apache Flink实现（支持批处理和流处理，内存计算）
2. **并行计算**: 支持多进程/多节点并行执行Map和Reduce操作
3. **性能测试**: 可以测试不同数据量下的加速比
4. **结果验证**: 自动验证MapReduce结果与顺序执行结果的一致性

## 安装要求

### 自定义MapReduce框架版本
- Python 3.6+
- 无需额外依赖（仅使用Python标准库）

### Hadoop Streaming版本
- Python 3.6+
- Hadoop 2.x 或 3.x（已安装并配置）
- HDFS已启动并可访问
- 环境变量`HADOOP_HOME`已设置（或hadoop命令在PATH中）

### Flink版本
- Python 3.7+
- Java 8 或 Java 11（Flink需要）
- PyFlink: `pip install apache-flink`
- （可选）Flink集群（用于集群模式）

## 使用方法

### 1. 生成测试数据

首先生成不同大小的测试数据（1K、1M、10M、100M）：

```bash
python generate_data.py
```

这将在`data/`目录下生成测试文件。

### 2. 使用自定义MapReduce框架

进入CustomMapReduce目录：

```bash
cd CustomMapReduce
```

#### 运行性能测试

```bash
python benchmark.py
```

该脚本会：
- 测试顺序执行的WordCount
- 测试MapReduce并行执行的WordCount
- 计算加速比
- 验证结果一致性
- 生成性能测试报告

#### 单独使用WordCount

```python
from wordcount import wordcount_mapreduce

# 准备数据（每行文本）
data = [
    "Hello World",
    "Hello Python",
    "Python is great"
]

# 执行WordCount
result = wordcount_mapreduce(data, num_workers=4)

# 查看结果
for word, count in sorted(result.items()):
    print(f"{word}: {count}")
```

### 3. 使用Hadoop Streaming

进入HadoopStreaming目录：

```bash
cd HadoopStreaming
```

#### 本地测试（无需Hadoop环境）

如果你还没有安装Hadoop，可以先在本地测试mapper和reducer的逻辑：

**测试mapper和reducer的基本功能：**
```bash
python test_hadoop_streaming.py
```

**使用本地文件运行完整的WordCount流程：**
```bash
# 使用测试数据（相对于项目根目录）
python test_local.py ../data/test_1M.txt -o results/local_result.txt

# 或指定mapper和reducer
python test_local.py ../data/test_1M.txt --mapper mapper.py --reducer reducer.py -o results/result.txt
```

这个脚本会：
- 模拟Hadoop Streaming的完整流程
- 从文件读取数据
- 运行mapper和reducer
- 输出WordCount结果
- 可以保存结果到文件

#### Hadoop环境准备

如果你有Hadoop环境，可以按以下步骤操作：

1. **确保Hadoop已安装并运行**
   ```bash
   hadoop version  # 检查Hadoop是否安装
   jps             # 检查Hadoop服务是否运行（应看到NameNode、DataNode等）
   ```

2. **准备HDFS目录**
   ```bash
   hdfs dfs -mkdir -p /user/hadoop/wordcount/input
   hdfs dfs -mkdir -p /user/hadoop/wordcount/output
   ```

3. **上传测试数据到HDFS**
   ```bash
   hdfs dfs -put ../data/test_1M.txt /user/hadoop/wordcount/input/
   ```

#### 运行Hadoop WordCount作业

**方法1：使用Python脚本**
```bash
python run_hadoop.py /user/hadoop/wordcount/input/test_1M.txt /user/hadoop/wordcount/output/test_1M
```

**方法2：使用Bash脚本**
```bash
chmod +x run_hadoop.sh
./run_hadoop.sh /user/hadoop/wordcount/input /user/hadoop/wordcount/output
```

**方法3：手动运行Hadoop Streaming命令**
```bash
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input /user/hadoop/wordcount/input \
  -output /user/hadoop/wordcount/output \
  -file mapper.py \
  -file reducer.py
```

#### 查看结果

```bash
# 查看输出文件
hdfs dfs -cat /user/hadoop/wordcount/output/part-00000 | head -20

# 下载结果到本地
hdfs dfs -get /user/hadoop/wordcount/output/part-00000 results/hadoop_result.txt
```

#### 运行Hadoop性能测试

**注意**：此脚本需要Hadoop环境。如果Hadoop未安装，会提示错误。

```bash
python benchmark_hadoop.py
```

该脚本会：
- 检查Hadoop环境
- 自动上传测试数据到HDFS
- 运行Hadoop WordCount作业
- 测试顺序执行和Hadoop执行的性能
- 计算加速比
- 验证结果一致性
- 生成性能测试报告

可以指定HDFS路径：
```bash
python benchmark_hadoop.py --hdfs-base /user/hadoop/wordcount
```

**如果没有Hadoop环境**，可以使用自定义MapReduce框架或Flink的性能测试：
```bash
# 自定义MapReduce
cd ../CustomMapReduce
python benchmark.py

# 或使用Flink（本地模式，无需集群）
cd ../Flink
python benchmark_flink.py
```

### 4. 使用Apache Flink

进入Flink目录：

```bash
cd Flink
```

#### 安装PyFlink

```bash
pip install apache-flink
```

#### 本地模式运行（推荐用于测试）

```bash
# 基本用法
python run_flink.py --input ../data/test_1M.txt --output results/flink_result.txt --local

# 指定并行度
python run_flink.py --input ../data/test_1M.txt --output results/flink_result.txt --local --parallelism 4
```

#### 集群模式运行（需要Flink集群）

```bash
# 确保Flink集群已启动
flink run -py wordcount_flink.py \
  --input hdfs://namenode:9000/input/test_1M.txt \
  --output hdfs://namenode:9000/output/wordcount
```

#### 运行Flink性能测试

```bash
python benchmark_flink.py

# 指定测试数据大小和并行度
python benchmark_flink.py --sizes 1K 1M 10M --parallelism 4
```

该脚本会：
- 测试顺序执行的WordCount（作为基准）
- 测试Flink执行的WordCount
- 计算加速比
- 验证结果一致性
- 生成性能测试报告

详细说明请参考 `Flink/README.md`

## MapReduce实现说明

### Map阶段
- 将输入数据（文本行）分割成单词
- 为每个单词输出`(word, 1)`键值对
- **自定义框架**：使用多进程并行处理不同的数据块
- **Hadoop**：Hadoop自动将数据分片并分配给不同的Map任务

### Shuffle阶段
- 将相同key的value分组
- 为Reduce阶段准备数据
- **自定义框架**：在内存中完成分组
- **Hadoop**：Hadoop自动完成网络传输和排序

### Reduce阶段
- 对每个单词的所有计数值求和
- 输出最终的单词频率统计
- **自定义框架**：使用多进程并行处理不同的key分组
- **Hadoop**：Hadoop自动将数据分配给不同的Reduce任务

## 性能测试结果

性能测试会显示：
- **顺序执行时间**: 单线程顺序执行的时间
- **MapReduce执行时间**: 多进程并行执行的时间
- **加速比**: 顺序时间 / MapReduce时间

注意：加速比受以下因素影响：
- CPU核心数
- 数据大小
- 数据分布
- 系统负载

对于小数据量（如1K），由于进程创建和通信开销，MapReduce可能比顺序执行慢。对于大数据量，MapReduce的优势会更明显。

## 注意事项

### 自定义MapReduce框架
1. 本项目实现的是简化的MapReduce框架，主要用于学习和演示
2. 适用于单机多核环境
3. 性能测试结果会因硬件配置而异
4. 对于小数据量，由于进程创建和通信开销，可能比顺序执行慢

### Hadoop Streaming
1. 需要Hadoop集群已正确配置并运行
2. 确保HDFS有足够的存储空间
3. 大数据量（如100M）的测试可能需要较长时间
4. 如果Hadoop集群有多个节点，可以充分利用分布式计算的优势
5. 首次运行可能需要较长时间（JVM启动、任务调度等）
6. 确保`mapper.py`和`reducer.py`有执行权限：
   ```bash
   chmod +x mapper.py reducer.py
   ```

## 扩展建议

- 添加更多MapReduce算法示例
- 实现分布式版本（使用网络通信）
- 添加更详细的性能分析工具
- 支持更多数据格式（JSON、CSV等）

## 许可证

本项目仅供学习和研究使用。

