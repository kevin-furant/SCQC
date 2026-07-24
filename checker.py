"""
校验与状态监控

逐个检查 Redis 中每个批次样本的：
  - file_check: R1/R2 文件在磁盘上是否存在
  - md5_check: 存在时计算 MD5 是否与预期一致
  - status: CHECKING → SUCCESS（全部通过）/ FAIL（MD5 不匹配）

当某批次所有样本均为 SUCCESS 时，自动触发 submit_wdl.py 启动 WDL 分析。

用法：
    # 一次性检查所有批次
    python checker.py

    # 检查指定批次
    python checker.py --batch <batch_name>

    # 持续监控模式（每 60 秒检查一次）
    python checker.py --watch --interval 60
"""

import argparse
import hashlib
import os
import subprocess
import sys
import time
from redis_db import db

# submit_wdl.py 路径（与本脚本同目录）
SUBMIT_WDL = os.path.join(os.path.dirname(os.path.abspath(__file__)), "submit_wdl.py")


def md5_file(filepath):
    """计算文件的 MD5 值（分块读取，避免大文件 OOM）"""
    hash_md5 = hashlib.md5()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()


def check_sample(r, batch, sample):
    """对单个样本执行文件存在性与 MD5 校验，返回当前状态"""
    key = f"sample:{batch}:{sample}"
    data = r.hgetall(key)
    if not data:
        print(f"  [警告] 样本 {sample} 在 Redis 中不存在，跳过")
        return None

    status = data.get("status", "CHECKING")
    # 已完成或失败的样本不再重复处理
    if status in ("SUCCESS", "FAIL"):
        return status

    r1 = data.get("r1", "")
    r2 = data.get("r2", "")
    expected_md5_r1 = data.get("md5_r1", "")
    expected_md5_r2 = data.get("md5_r2", "")

    # ── 文件存在性校验 ──
    r1_exists = os.path.isfile(r1) if r1 else False
    r2_exists = os.path.isfile(r2) if r2 else False

    # 文件还没上传上来，保持 CHECKING
    if not r1_exists or not r2_exists:
        print(f"  [{sample}] 文件未就绪: R1={r1_exists} R2={r2_exists}，保持 CHECKING")
        return "CHECKING"

    pipe = r.pipeline()

    # 标记 file_check 为通过
    pipe.hset(key, "file_check", "SUCCESS")

    # ── MD5 校验 ──
    md5_ok = True
    try:
        if expected_md5_r1:
            actual_md5_r1 = md5_file(r1)
            if actual_md5_r1 != expected_md5_r1:
                print(f"  [{sample}] MD5 不匹配 R1: 预期={expected_md5_r1} 实际={actual_md5_r1}")
                pipe.hset(key, "md5_check", "FAIL")
                md5_ok = False

        if md5_ok and expected_md5_r2:
            actual_md5_r2 = md5_file(r2)
            if actual_md5_r2 != expected_md5_r2:
                print(f"  [{sample}] MD5 不匹配 R2: 预期={expected_md5_r2} 实际={actual_md5_r2}")
                pipe.hset(key, "md5_check", "FAIL")
                md5_ok = False

        if md5_ok:
            pipe.hset(key, "md5_check", "SUCCESS")
    except Exception as e:
        print(f"  [{sample}] MD5 计算异常: {e}")
        pipe.hset(key, "md5_check", "FAIL")
        md5_ok = False

    # ── 更新总体状态 ──
    final_status = "SUCCESS" if md5_ok else "FAIL"
    pipe.hset(key, "status", final_status)

    if final_status == "SUCCESS":
        # 该批次已校验通过的样本数 +1
        pipe.hincrby(f"batch:{batch}", "checked_count", 1)

    pipe.execute()

    if final_status == "SUCCESS":
        print(f"  [{sample}] ✅ 全部校验通过")
    else:
        print(f"  [{sample}] ❌ MD5 校验失败")

    return final_status


def check_batch(r, batch):
    """检查指定批次的所有样本"""
    samples = r.smembers(f"batch:{batch}:samples")
    if not samples:
        print(f"批次 [{batch}] 无样本数据，跳过")
        return

    total = int(r.hget(f"batch:{batch}", "total_samples") or 0)
    print(f"\n{'='*50}")
    print(f"批次 [{batch}] — 共 {total} 个样本")
    print(f"{'='*50}")

    success_count = 0
    for sample in sorted(samples):
        status = check_sample(r, batch, sample)
        if status == "SUCCESS":
            success_count += 1

    print(f"\n批次 [{batch}] 当前进度: {success_count}/{total}")

    # ── 全部完成则触发 WDL 流程 ──
    if success_count >= total > 0:
        print(f"\n🎯 批次 [{batch}] 全部 {total} 个样本校验通过，触发 WDL 分析流程...")
        trigger_analysis(batch, samples)


def check_all_batches(r):
    """扫描 Redis 中所有批次"""
    cursor = 0
    batch_keys = set()
    while True:
        cursor, keys = r.scan(cursor=cursor, match="batch:*", count=1000)
        for key in keys:
            # 只处理 batch:{name} 格式（不含冒号后缀的）
            if key.count(":") == 1:
                batch_keys.add(key.split(":")[1])
        if cursor == 0:
            break

    if not batch_keys:
        print("Redis 中无批次数据")
        return

    for batch in sorted(batch_keys):
        check_batch(r, batch)


def trigger_analysis(batch, samples):
    """
    触发 WDL 分析流程。
    调用 submit_wdl.py 启动 WDL 流程。
    """
    cmd = [sys.executable, SUBMIT_WDL, batch]
    print(f"  执行: {' '.join(cmd)}")
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if result.returncode == 0:
            print(f"  ✅ WDL 流程启动成功: {result.stdout.strip()}")
        else:
            print(f"  ❌ WDL 流程启动失败 (code={result.returncode}): {result.stderr.strip()}")
    except Exception as e:
        print(f"  ❌ 调用 submit_wdl.py 异常: {e}")


def main():
    parser = argparse.ArgumentParser(description="SCQC 样本校验监控")
    parser.add_argument("--batch", help="指定批次名，不指定则检查所有批次")
    parser.add_argument("--watch", action="store_true", help="持续监控模式")
    parser.add_argument("--interval", type=int, default=60, help="监控间隔（秒），默认 60s")
    args = parser.parse_args()

    with db as r:
        if args.watch:
            print(f"持续监控模式，每 {args.interval}s 检查一次 (Ctrl+C 退出)\n")
            while True:
                if args.batch:
                    check_batch(r, args.batch)
                else:
                    check_all_batches(r)
                time.sleep(args.interval)
        else:
            if args.batch:
                check_batch(r, args.batch)
            else:
                check_all_batches(r)


if __name__ == "__main__":
    main()
