#!/bin/bash
# Hadoop Streaming WordCount运行脚本
# 使用方法: ./run_hadoop.sh <input_path> <output_path>

if [ $# -lt 2 ]; then
    echo "使用方法: $0 <hdfs_input_path> <hdfs_output_path>"
    echo "示例: $0 /user/hadoop/input /user/hadoop/output"
    exit 1
fi

INPUT_PATH=$1
OUTPUT_PATH=$2

# 获取脚本所在目录
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
MAPPER="$SCRIPT_DIR/mapper.py"
REDUCER="$SCRIPT_DIR/reducer.py"

# 检查文件是否存在
if [ ! -f "$MAPPER" ]; then
    echo "错误: Mapper文件不存在: $MAPPER"
    exit 1
fi

if [ ! -f "$REDUCER" ]; then
    echo "错误: Reducer文件不存在: $REDUCER"
    exit 1
fi

# 查找hadoop-streaming jar
HADOOP_HOME=${HADOOP_HOME:-/usr/local/hadoop}
STREAMING_JAR=""

# 尝试多个可能的位置
for path in \
    "$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming"*.jar \
    "/usr/local/hadoop/share/hadoop/tools/lib/hadoop-streaming"*.jar \
    "/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming"*.jar
do
    if [ -f $path ]; then
        STREAMING_JAR=$path
        break
    fi
done

if [ -z "$STREAMING_JAR" ]; then
    echo "错误: 未找到hadoop-streaming jar文件"
    echo "请设置HADOOP_HOME环境变量或手动指定jar路径"
    exit 1
fi

echo "============================================================"
echo "运行Hadoop Streaming WordCount作业"
echo "============================================================"
echo "输入路径: $INPUT_PATH"
echo "输出路径: $OUTPUT_PATH"
echo "Mapper: $MAPPER"
echo "Reducer: $REDUCER"
echo "Streaming JAR: $STREAMING_JAR"
echo "============================================================"
echo ""

# 删除已存在的输出目录
hdfs dfs -rm -r -f "$OUTPUT_PATH" 2>/dev/null

# 运行Hadoop Streaming作业
hadoop jar "$STREAMING_JAR" \
    -mapper "python3 $MAPPER" \
    -reducer "python3 $REDUCER" \
    -input "$INPUT_PATH" \
    -output "$OUTPUT_PATH" \
    -file "$MAPPER" \
    -file "$REDUCER"

if [ $? -eq 0 ]; then
    echo ""
    echo "✓ WordCount作业执行成功！"
    echo "结果保存在: $OUTPUT_PATH"
    echo ""
    echo "查看结果:"
    echo "  hdfs dfs -cat $OUTPUT_PATH/part-00000 | head -20"
else
    echo ""
    echo "✗ WordCount作业执行失败"
    exit 1
fi

