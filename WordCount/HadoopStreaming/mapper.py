#!/usr/bin/env python3
"""
Hadoop Streaming Map函数
从标准输入读取文本行，输出(word, 1)键值对
"""
import sys
import re


def main():
    """
    Map函数：读取输入，输出(word, 1)键值对
    Hadoop Streaming会从标准输入读取数据
    """
    for line in sys.stdin:
        # 去除行尾换行符
        line = line.strip()
        if not line:
            continue
        
        # 使用正则表达式提取单词（只包含字母和数字）
        words = re.findall(r'\b[a-zA-Z0-9]+\b', line.lower())
        
        # 输出每个单词和计数1
        for word in words:
            # Hadoop Streaming要求输出格式：key\tvalue
            print(f"{word}\t1")


if __name__ == "__main__":
    main()

