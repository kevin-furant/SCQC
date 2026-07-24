# SCQC — 单细胞数据质控自动化流程

通过监控上游上传的下机数据列表，将数据写入 Redis Hash，当 Redis 中全部样本完成校验后，自动启动 WDL 分析流程。

## 架构概览

```
samples.csv  ──→  batch_init.py  ──→  Redis（初始化样本数据）
                                              │
                                      checker.py（监控校验）
                                         ├── 文件存在性检查
                                         ├── MD5 校验
                                         └── 全部通过 ──→  submit_wdl.py
                                                              │
                                                    Cromwell + pipeline.wdl
```

## 目录结构

```
SCQC/
├── README.md              # 本文件
├── redis_db.py            # Redis 数据库连接
├── batch_init.py          # 批次数据初始化入库
├── checker.py             # 校验与状态监控
├── submit_wdl.py          # WDL 流程提交
└── pipeline.wdl           # WDL 主流程（需自行填写）
```

## 环境要求

- Python 3.8+
- Redis 服务（默认 localhost:6379）
- `redis` Python 包（`pip install redis`）
- Java（运行 Cromwell）
- Cromwell JAR（[下载地址](https://github.com/broadinstitute/cromwell/releases)）

## 配置说明

| 环境变量 | 默认值 | 说明 |
|----------|--------|------|
| `REDIS_HOST` | localhost | Redis 地址 |
| `REDIS_PORT` | 6379 | Redis 端口 |
| `REDIS_DB` | 0 | Redis 数据库编号 |
| `CROMWELL_JAR` | /path/to/cromwell.jar | Cromwell JAR 路径 |
| `WORKFLOW_OPTIONS` | （空） | Cromwell options.json 路径 |

## Redis Key 设计

| Key | 类型 | 说明 |
|-----|------|------|
| `sample:{batch}:{sample}` | Hash | 样本详情（sample, r1, r2, md5_r1, md5_r2, file_check, md5_check, status） |
| `batch:{batch}` | Hash | 批次统计（total_samples, checked_count） |
| `batch:{batch}:samples` | Set | 该批次所有样本名列表 |

### 状态字段说明

每个样本 Hash 中的 `status` 字段：

| 状态 | 说明 |
|------|------|
| `CHECKING` | 初始状态，待校验 |
| `SUCCESS` | 文件存在且 MD5 校验通过 |
| `FAIL` | 文件存在但 MD5 校验不匹配 |

`file_check` 和 `md5_check` 字段取值：`WAITING` / `SUCCESS` / `FAIL`

## 使用流程

### 1. 准备样本列表 CSV

CSV 文件**无表头**，按顺序填写（支持制表符或逗号分隔）：

```
SampleA	/data/SampleA_R1.fastq.gz	/data/SampleA_R2.fastq.gz	d41d8cd98f00b204e9800998ecf8427e	d41d8cd98f00b204e9800998ecf8427e
SampleB	/data/SampleB_R1.fastq.gz	/data/SampleB_R2.fastq.gz	9e107d9d372bb6826bd81d3542a419d6	9e107d9d372bb6826bd81d3542a419d6
```

每列：`sample  r1  r2  md5_r1  md5_r2`（md5 列为空则跳过 MD5 校验）

### 2. 初始化批次数据入库

```bash
python batch_init.py <批次名称> <样本列表.csv>

# 示例：
python batch_init.py NPZ-1 samples.csv
```

### 3. 启动校验监控

**一次性检查：**

```bash
# 检查所有批次
python checker.py

# 检查指定批次
python checker.py --batch NPZ-1
```

**持续监控模式（推荐）：**

```bash
# 每 60 秒检查一次（Ctrl+C 退出）
python checker.py --watch --interval 60
```

当批次中全部样本校验通过（SUCCESS 数量 = total_samples），`checker.py` **自动调用 `submit_wdl.py`** 启动 WDL 分析流程。

### 4. 手动提交 WDL 流程

```bash
python submit_wdl.py <批次名称>
```

## 完整运行示例

```bash
# 1. 初始化
python batch_init.py NPZ-1 /data/input/NPZ-1_samples.csv

# 2. 启动持续监控（默认 60 秒间隔）
python checker.py --watch --interval 60

# 终端输出示例：
# ==================================================
# 批次 [NPZ-1] — 共 5 个样本
# ==================================================
#   [Sample001] 文件未就绪: R1=False R2=False，保持 CHECKING
#     ...（等待数据上传）
#   [Sample001] ✅ 全部校验通过
#   [Sample002] ✅ 全部校验通过
#     ...
# 批次 [NPZ-1] 当前进度: 5/5
# 🎯 批次 [NPZ-1] 全部 5 个样本校验通过，触发 WDL 分析流程...
```

## 定制 WDL 输入

`submit_wdl.py` 中的 `build_inputs()` 函数负责构建 Cromwell inputs JSON。默认输出格式如下：

```json
{
  "SCQC.batch_name": "NPZ-1",
  "SCQC.samples": [
    {"sample": "SampleA", "r1": "/data/SampleA_R1.fastq.gz", "r2": "/data/SampleA_R2.fastq.gz"},
    {"sample": "SampleB", "r1": "/data/SampleB_R1.fastq.gz", "r2": "/data/SampleB_R2.fastq.gz"}
  ]
}
```

如果 WDL 的输入结构不同，修改 `build_inputs()` 函数即可。
