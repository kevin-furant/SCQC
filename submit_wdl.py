"""
WDL 流程提交

当某批次全部样本校验通过（SUCCESS）后，从 Redis 读取样本数据，
生成 Cromwell inputs JSON，并通过 subprocess 调用 Cromwell 执行 WDL 流程。

用法：
    python submit_wdl.py <batch_name>
"""

import json
import os
import subprocess
import sys
import time
from redis_db import db

# ── 以下路径请根据实际环境修改 ──
CROMWELL_JAR = os.getenv("CROMWELL_JAR", "/path/to/cromwell.jar")
WDL_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pipeline.wdl")
WORKFLOW_OPTIONS = os.getenv("WORKFLOW_OPTIONS", "")  # 可选: options.json
# ──────────────────────────────


def build_inputs(batch, samples_data):
    """
    根据批次样本数据构建 Cromwell inputs JSON。

    默认按 JSON Array 格式组织样本列表，方便 WDL 中 scatter 处理。
    你可以在 WDL 中定义类似以下结构来接收：
        Array[Struct{sample: String, r1: File, r2: File}]
    如果你们的 WDL 输入结构不同，修改此函数即可。
    """
    sample_list = []
    for data in samples_data:
        sample_list.append({
            "sample": data["sample"],
            "r1": data["r1"],
            "r2": data["r2"],
        })

    inputs = {
        f"SCQC.batch_name": batch,
        f"SCQC.samples": sample_list,
    }
    return inputs


def collect_batch_samples(r, batch):
    """从 Redis 收集批次下所有已通过校验的样本信息"""
    samples = r.smembers(f"batch:{batch}:samples")
    if not samples:
        print(f"错误：批次 [{batch}] 无样本数据")
        sys.exit(1)

    total = int(r.hget(f"batch:{batch}", "total_samples") or 0)
    checked = int(r.hget(f"batch:{batch}", "checked_count") or 0)

    if checked < total:
        print(f"错误：批次 [{batch}] 尚未全部校验完成 ({checked}/{total})")
        print("请先运行 checker.py 完成校验")
        sys.exit(1)

    samples_data = []
    for sample in sorted(samples):
        key = f"sample:{batch}:{sample}"
        data = r.hgetall(key)
        if not data:
            print(f"  [警告] 样本 {sample} 数据在 Redis 中丢失，跳过")
            continue
        status = data.get("status", "")
        if status != "SUCCESS":
            print(f"  [警告] 样本 {sample} 状态为 {status}（非 SUCCESS），跳过")
            continue
        samples_data.append(data)

    if not samples_data:
        print(f"错误：批次 [{batch}] 无有效 SUCCESS 样本")
        sys.exit(1)

    return samples_data


def run_cromwell(inputs_json):
    """通过 subprocess 调用 Cromwell 执行 WDL 流程"""
    if not os.path.isfile(WDL_PATH):
        print(f"错误：WDL 文件不存在: {WDL_PATH}")
        sys.exit(1)

    # 写入 inputs JSON（加时间戳避免覆盖）
    inputs_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        f"inputs_{int(time.time())}.json",
    )
    with open(inputs_path, "w", encoding="utf-8") as f:
        json.dump(inputs_json, f, indent=2, ensure_ascii=False)
    print(f"  inputs JSON 已写入: {inputs_path}")

    # 构建 Cromwell 命令
    cmd = [
        "java", "-jar", CROMWELL_JAR, "run",
        "--inputs", inputs_path,
    ]
    if WORKFLOW_OPTIONS:
        cmd.extend(["--options", WORKFLOW_OPTIONS])
    cmd.append(WDL_PATH)

    print(f"  执行命令: {' '.join(cmd)}")
    print("  Cromwell 输出:")
    print("-" * 60)

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        check=False,
    )

    print(result.stdout)
    if result.stderr:
        print("  [stderr]", result.stderr)

    if result.returncode == 0:
        print("-" * 60)
        print(f"  ✅ WDL 流程执行成功")
    else:
        print("-" * 60)
        print(f"  ❌ WDL 流程执行失败 (exit code={result.returncode})")
        sys.exit(result.returncode)


def main():
    if len(sys.argv) != 2:
        print("用法: python submit_wdl.py <batch_name>")
        sys.exit(1)

    batch = sys.argv[1]

    with db as r:
        print(f"读取批次 [{batch}] 样本数据...")
        samples_data = collect_batch_samples(r, batch)
        print(f"  共 {len(samples_data)} 个样本通过校验")

        inputs_json = build_inputs(batch, samples_data)
        print(f"  生成的输入: {json.dumps(inputs_json, indent=2, ensure_ascii=False)}")

        run_cromwell(inputs_json)


if __name__ == "__main__":
    main()
