# Hadoop Streaming实现

使用Hadoop Streaming API实现的WordCount算法。

## 文件说明

- `mapper.py` - Map函数，从标准输入读取数据，输出(word, 1)键值对
- `reducer.py` - Reduce函数，统计单词频率
- `run_hadoop.py` - Python脚本，用于运行Hadoop作业
- `run_hadoop.sh` - Bash脚本，用于运行Hadoop作业
- `benchmark_hadoop.py` - Hadoop性能测试脚本
- `test_hadoop_streaming.py` - 测试mapper和reducer逻辑（无需Hadoop）
- `test_local.py` - 本地完整WordCount测试（无需Hadoop）

## 使用方法

### 本地测试（无需Hadoop）

```bash
cd HadoopStreaming

# 测试mapper和reducer逻辑
python test_hadoop_streaming.py

# 使用本地文件运行完整流程
python test_local.py ../data/test_1M.txt -o result.txt
```

### Hadoop环境运行

```bash
cd HadoopStreaming

# 运行Hadoop作业
python run_hadoop.py /user/hadoop/input /user/hadoop/output

# 或使用Bash脚本
./run_hadoop.sh /user/hadoop/input /user/hadoop/output

# 性能测试
python benchmark_hadoop.py
```

## 特点

- 符合Hadoop Streaming标准
- 可以在Hadoop集群上运行
- 支持本地测试（无需Hadoop环境）

