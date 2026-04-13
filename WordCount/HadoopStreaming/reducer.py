#!/usr/bin/env python3
"""
Hadoop Streaming Reduce函数
从标准输入读取排序后的(word, 1)键值对，统计每个单词的总数
"""
import sys


def main():
    """
    Reduce函数：统计相同单词的出现次数
    Hadoop Streaming会自动将相同key的数据分组后输入
    """
    current_word = None
    current_count = 0
    
    for line in sys.stdin:
        # 去除行尾换行符
        line = line.strip()
        if not line:
            continue
        
        # 解析key-value对（格式：word\tcount）
        try:
            word, count = line.split('\t', 1)
            count = int(count)
        except ValueError:
            # 如果格式不正确，跳过这一行
            continue
        
        # 如果遇到新的单词，输出上一个单词的统计结果
        if current_word and word != current_word:
            print(f"{current_word}\t{current_count}")
            current_count = 0
        
        # 更新当前单词和计数
        current_word = word
        current_count += count
    
    # 输出最后一个单词的统计结果
    if current_word:
        print(f"{current_word}\t{current_count}")


if __name__ == "__main__":
    main()

