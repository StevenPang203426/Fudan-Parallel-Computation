"""
生成不同大小的测试数据
"""
import random
import os


# 常用单词列表
WORDS = [
    "the", "be", "to", "of", "and", "a", "in", "that", "have", "i",
    "it", "for", "not", "on", "with", "he", "as", "you", "do", "at",
    "this", "but", "his", "by", "from", "they", "we", "say", "her", "she",
    "or", "an", "will", "my", "one", "all", "would", "there", "their", "what",
    "so", "up", "out", "if", "about", "who", "get", "which", "go", "me",
    "when", "make", "can", "like", "time", "no", "just", "him", "know", "take",
    "people", "into", "year", "your", "good", "some", "could", "them", "see", "other",
    "than", "then", "now", "look", "only", "come", "its", "over", "think", "also",
    "back", "after", "use", "two", "how", "our", "work", "first", "well", "way",
    "even", "new", "want", "because", "any", "these", "give", "day", "most", "us",
    "python", "programming", "computer", "algorithm", "data", "structure", "code",
    "function", "variable", "class", "object", "method", "library", "framework"
]


def generate_text_file(size_bytes: int, output_file: str):
    """
    生成指定大小的文本文件
    
    Args:
        size_bytes: 目标文件大小（字节）
        output_file: 输出文件路径
    """
    words_written = 0
    bytes_written = 0
    
    with open(output_file, 'w', encoding='utf-8') as f:
        while bytes_written < size_bytes:
            # 随机选择1-15个单词组成一行
            num_words = random.randint(1, 15)
            words = random.choices(WORDS, k=num_words)
            line = ' '.join(words) + '\n'
            
            line_bytes = len(line.encode('utf-8'))
            if bytes_written + line_bytes > size_bytes:
                # 如果加上这行会超过目标大小，调整最后一行
                remaining = size_bytes - bytes_written
                if remaining > 20:  # 确保有足够空间写一些内容
                    words = random.choices(WORDS, k=random.randint(1, 5))
                    line = ' '.join(words) + '\n'
                    line_bytes = len(line.encode('utf-8'))
                    if line_bytes <= remaining:
                        f.write(line)
                        bytes_written += line_bytes
                break
            
            f.write(line)
            bytes_written += line_bytes
            words_written += num_words
    
    actual_size = os.path.getsize(output_file)
    print(f"生成文件: {output_file}")
    print(f"  目标大小: {size_bytes:,} 字节")
    print(f"  实际大小: {actual_size:,} 字节")
    print(f"  单词数: {words_written:,}\n")


def main():
    """生成不同大小的测试数据"""
    # 创建data目录
    os.makedirs('data', exist_ok=True)
    
    # 定义不同大小的数据
    sizes = {
        '1K': 1024,           # 1KB
        '1M': 1024 * 1024,    # 1MB
        '10M': 10 * 1024 * 1024,  # 10MB
        '100M': 100 * 1024 * 1024  # 100MB
    }
    
    print("开始生成测试数据...\n")
    
    for name, size in sizes.items():
        output_file = f"data/test_{name}.txt"
        generate_text_file(size, output_file)
    
    print("所有测试数据生成完成！")


if __name__ == "__main__":
    main()

