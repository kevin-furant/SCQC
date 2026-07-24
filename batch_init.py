"""
批次数据初始化入库

将样本信息（sample, r1, r2, md5_r1, md5_r2）从 CSV 写入 Redis，
每条样本存储为一个 Hash，并记录批次总样本数。

CSV 格式示例（无表头，按顺序）：
    SampleA,/data/SampleA_R1.fastq.gz,/data/SampleA_R2.fastq.gz,d41d8cd98f00b204e9800998ecf8427e,d41d8cd98f00b204e9800998ecf8427e

用法：
    python batch_init.py <batch_name> <samples.csv>
"""

import csv
import sys
from redis_db import db


def init_batch(batch, csv_path):
    """
    从 CSV 读取样本列表并写入 Redis。

    Redis Key 设计:
      - sample:{batch}:{sample_name}  →  Hash（样本详情）
      - batch:{batch}                 →  Hash（total_samples、checked_count 等）
      - batch:{batch}:samples         →  Set （该批次所有 sample name，便于遍历）
    """
    samples = []

    with open(csv_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=",")
        for row in reader:
            # 跳过空行
            if not row or all(cell.strip() == "" for cell in row):
                continue
            # 至少需要 sample, r1, r2 三列
            sample = row[0].strip()
            r1 = row[1].strip() if len(row) > 1 else ""
            r2 = row[2].strip() if len(row) > 2 else ""
            md5_r1 = row[3].strip() if len(row) > 3 else ""
            md5_r2 = row[4].strip() if len(row) > 4 else ""

            if not sample:
                print(f"  [跳过] 空样本名: {row}")
                continue

            samples.append((sample, r1, r2, md5_r1, md5_r2))

    if not samples:
        print("错误：CSV 中无有效样本数据")
        sys.exit(1)

    with db as r:
        pipe = r.pipeline()

        for sample, r1, r2, md5_r1, md5_r2 in samples:
            key = f"sample:{batch}:{sample}"
            pipe.hset(
                key,
                mapping={
                    "sample": sample,
                    "r1": r1,
                    "r2": r2,
                    "md5_r1": md5_r1,
                    "md5_r2": md5_r2,
                    "file_check": "WAITING",
                    "md5_check": "WAITING",
                    "status": "CHECKING",
                },
            )
            # 将样本名加入批次集合
            pipe.sadd(f"batch:{batch}:samples", sample)

        # 记录批次总样本数
        pipe.hset(f"batch:{batch}", "total_samples", len(samples))
        pipe.hset(f"batch:{batch}", "checked_count", 0)

        pipe.execute()

    print(f"批次 [{batch}] 初始化完成，共 {len(samples)} 个样本")


def main():
    if len(sys.argv) != 3:
        print("用法: python batch_init.py <batch_name> <samples.csv>")
        sys.exit(1)

    batch = sys.argv[1]
    csv_path = sys.argv[2]
    init_batch(batch, csv_path)


if __name__ == "__main__":
    main()
