# 归档区间恢复服务（Archive Range Recovery）

只按 **偏移 + 长度** 读取归档对象的一段字节；底层条带采用
**两份等长数据片 `a`/`b` + 一份 XOR 校验片 `p`**（`p = a XOR b`），
每个整片的 SHA-256 记录在清单（manifest）中。所需数据片超时或摘要校验
失败时，用同条带另外两片 XOR 还原并再次核对摘要；只有整段涉及的所有条带
都通过校验才返回原始字节，否则返回 `502 stripe_blocked` 并列出受阻条带及
每片的诊断信息。

条带宽度可以**在线调整**：`POST .../restripe` 先从现有分片校验还原原文，
再按新宽度以同样的 2+1 格式重新生成分片与清单，原子切换；切换期间区间
读取照常，重启后保持新宽度（见第 3 节）。

`docker compose` 同时启动：

* `api`：FastAPI 区间取数服务（默认 `http://localhost:8000`，交互文档 `/docs`）；
* `shard-source`：本地 HTTP 分片源，内置可编程的**超时 / 损坏 / 500 / 延迟**
  故障注入（默认 `http://localhost:8081`），首次启动自动生成确定性演示数据。

## 1. 数据布局与清单

演示对象 `demo-archive-001`：`object_size = 180000` 字节，
`stripe_data_bytes = 65536`（每条带承载 64 KiB 原文），
`slice_bytes = 32768`（`a`/`b`/`p` 各 32 KiB），共 **3 条带**。
最后一条带原文不足 64 KiB 时用 `0x00` 补齐到等长三片，清单中的
`object_size` 保证 API 不会返回填充字节。

磁盘布局（由 `shard_source/seed.py` 确定性生成，固定随机种子，可重复）：

```
data/objects/demo-archive-001/
├── object.bin                     # 原始对象（仅用于比对/演示，不由分片源提供）
├── manifest.json                   # 几何参数 + 每片 SHA-256 + 整对象 SHA-256
└── stripes/
    ├── 0/{a,b,p}.bin
    ├── 1/{a,b,p}.bin
    └── 2/{a,b,p}.bin
```

清单关键字段：

```json
{
  "version": 1,
  "encoding": "xor-2data+1parity",
  "object_id": "demo-archive-001",
  "object_size": 180000,
  "object_sha256": "e53a8e5e…",
  "stripe_data_bytes": 65536,
  "slice_bytes": 32768,
  "stripe_count": 3,
  "stripes": [
    {"stripe": 0, "slices": {"a": {"sha256": "…"}, "b": {"sha256": "…"}, "p": {"sha256": "…"}}}
  ]
}
```

条带 `s` 覆盖对象区间 `[s*65536, min((s+1)*65536, object_size))`；
片 `a` 对应该条带前 32768 字节，片 `b` 对应后 32768 字节。

## 2. API

### `GET /api/v1/objects/{object_id}/range?offset=<n>&length=<n>`

返回 `application/octet-stream`，内容为对象的原始字节
（`[offset, min(offset+length, object_size))`）。

响应头：

| 头 | 含义 |
| --- | --- |
| `Content-Length` / `X-Length` | 实际返回字节数（请求超出对象末尾时会截断，并加 `X-Range-Clamped: true`） |
| `X-Stripes-Accessed` | 本次区间实际访问的条带号，如 `0,1` |
| `X-Recovered-Stripes` | 发生过 XOR 还原的条带号；无则 `none` |
| `X-Stripe-Data-Bytes` / `X-Layout-Generation` | 本次读取使用的条带宽度 / 布局代次（restripe 后会变） |
| `X-Verification` | `sha256-slice-manifest`，每片均按清单核对 |
| `X-Object-Id` / `X-Offset` / `X-Object-Size` | 回显定位信息 |

其他端点：

* `GET /range?offset=&length=` —— 针对清单中唯一对象的便捷别名；
* `GET /api/v1/objects/{object_id}/meta` —— 几何参数与全部片摘要；
* `POST /api/v1/objects/{object_id}/restripe` —— 在线调整条带宽度（见第 3 节）；
* `GET /healthz` —— 健康检查（含 `manifest_loaded`）；
* `GET /docs` —— FastAPI Swagger UI。

错误约定：

| 状态码 | 错误码 | 场景 |
| --- | --- | --- |
| 404 | `unknown_object` | 对象 ID 与清单不符 |
| 413 | `range_too_large` | `length` 超过 `MAX_RANGE_BYTES`（默认 64 MiB） |
| 416 | `range_not_satisfiable` | `offset >= object_size` |
| 422 | （FastAPI 校验） | 缺 `length`、`offset<0` 等 |
| 503 | `manifest_unavailable` | 启动后仍拿不到清单 |
| **502** | **`stripe_blocked`** | 有覆盖条带无法恢复；响应体给出 `blocked_stripes[].slices[]` 每片状态与原因，**不返回任何对象字节** |

受阻响应示例（两条片同时损坏时的真实输出，见下文自测）：

```json
{
  "error": "stripe_blocked",
  "stripes_accessed": [0, 1],
  "blocked_stripes": [
    {
      "stripe": 1,
      "reason": "needed slice a not trustworthy (sha256 mismatch: …); slices received: a,b; …",
      "slices": [
        {"slice": "a", "state": "failed", "via": "direct", "error": "sha256 mismatch: …"},
        {"slice": "b", "state": "verified", "via": "direct", "sha256": "5404…"},
        {"slice": "p", "state": "failed", "via": "direct", "error": "timeout: GET …/1/p timed out after 2s: "}
      ]
    }
  ]
}
```

### 恢复决策（`api/app/recovery.py`）

1. 由 `offset/length` 精确计算覆盖条带 `[first, last]`，**只对这些条带发请求**；
2. 每条带先并发取区间实际需要的数据片（跨 `a/b` 边界才取两片），逐片做
   长度与 SHA-256 校验； parity 片在正常路径上**根本不访问**；
3. 任一所需数据片超时 / 网络错误 / HTTP 非 200 / 长度不符 / 摘要不符：
   补取该条带其余片，用另两片 XOR 出目标片，并要求还原结果的 SHA-256
   等于清单摘要，才标记 `recovered`；
4. 所有覆盖条带的所需数据片均可信（直接验证或还原后核对）才拼接返回；
   否则聚合为 `stripe_blocked`。由于摘要门控，即使被取用的另两片本身被
   污染，错误还原也无法通过核对，条带会被正确判为受阻。

## 3. 在线调整条带宽度（restripe）

`POST /api/v1/objects/{object_id}/restripe`，请求体：

```json
{"stripe_data_bytes": 16384}
```

新宽度以字节为单位，**须为正偶数**（两条等长数据片），否则
`422 invalid_stripe_width`；另有可配置上限 `RESTRIPE_MAX_STRIPE_DATA_BYTES`
（默认 256 MiB）与 `RESTRIPE_MAX_STRIPE_COUNT`（默认 1 000 000）。执行流程：

1. **还原原文**：按当前清单逐条带取片、逐片 SHA-256 校验（必要时用另两片
   XOR 还原），拼出完整对象后再核对整对象 `object_sha256`；
2. **重编码**：按新宽度以同样的 `xor-2data+1parity` 格式生成全部新分片与
   新清单（对象名、`object_size`、`object_sha256` 保持不变）；
3. **暂存**：新布局先写入 `objects/<id>/.restripe-staging/`，完成后原子改名
   为 `layouts/<代>/`——此阶段区间读取完全不受影响；
4. **切换**：等待在途读结束后，用 `os.replace` 原子替换
   `objects/<id>/manifest.json`（清单中的 `layout_dir` 指向新布局），同时
   切换内存清单。`manifest.json` 是唯一指针，替换前任何时刻磁盘上都是一套
   完整旧布局，替换后是新布局；
5. 切换成功后删除被替换的旧布局目录。

语义保证：

* **生成期间读取照常**：第 1–3 步不阻塞读；**每次读取只用一套布局**
  （请求开始时快照清单，提交点等待在途读结束，新读在提交后看到新宽度）；
* **切换成功后**：区间读取与 `/meta` 立即采用新宽度；`manifest.json` 已落盘，
  **重启后也一样**（API 重启重新拉取清单，分片源按清单 `layout_dir` 解析
  分片目录）；启动时自动清理上次中断残留的暂存目录与未被清单引用的布局；
* **失败时读取继续使用原布局**：
  * 原文无法还原（某条带两片同时不可用）→ `502 restripe_source_blocked`，
    附受阻条带明细；
  * 写盘失败 → `500 restripe_write_failed`，暂存目录被清理；
  * 切换前停机 / `kill -9` → 磁盘指针未动，重启后仍是原布局，残留暂存物
    在下次启动时被回收；
  * 已有 restripe 在执行 → `409 restripe_in_progress`；
  * 提交等待在途读超过 `RESTRIPE_COMMIT_WAIT_SECONDS`（默认 30s）→
    `503 restripe_commit_timeout`，旧布局不变。

成功响应（`changed: true`；宽度相同则 `changed: false` 且不落盘）：

```json
{
  "ok": true, "changed": true,
  "object_id": "demo-archive-001", "object_size": 180000,
  "previous_stripe_data_bytes": 65536, "stripe_data_bytes": 16384,
  "slice_bytes": 8192, "stripe_count": 11,
  "layout_generation": 2, "layout_dir": "layouts/000002",
  "reads_drained_at_commit": 3, "timing_ms": {"reconstruct": 42.1, "...": "..."}
}
```

### 调整前后读取同一区间（Docker Compose 示例）

```bash
docker compose up -d --build

# 调整前：区间 [65480,65640) 跨 64 KiB 条带边界，访问条带 0,1
curl -sS -D - -o /tmp/before.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=65480&length=160' \
  | grep -iE 'x-stripe-data-bytes|x-stripes-accessed'
#   X-Stripe-Data-Bytes: 65536
#   X-Stripes-Accessed: 0,1

# 切换条带宽度为 16384 字节
curl -sS -X POST 'http://localhost:8000/api/v1/objects/demo-archive-001/restripe' \
  -H 'Content-Type: application/json' -d '{"stripe_data_bytes": 16384}' | python3 -m json.tool

# 调整后：同一区间字节完全一致，但按新宽度访问条带 3,4
curl -sS -D - -o /tmp/after.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=65480&length=160' \
  | grep -iE 'x-stripe-data-bytes|x-stripes-accessed'
#   X-Stripe-Data-Bytes: 16384
#   X-Stripes-Accessed: 3,4
cmp /tmp/before.bin /tmp/after.bin && echo 'same bytes'

# 元数据同样采用新宽度；重启后保持
curl -s http://localhost:8000/api/v1/objects/demo-archive-001/meta | python3 -m json.tool | head -8
docker compose restart api && sleep 3
curl -s http://localhost:8000/api/v1/objects/demo-archive-001/meta \
  | python3 -c 'import json,sys; print("width after restart:", json.load(sys.stdin)["stripe_data_bytes"])'

# 恢复 65536（restripe 会改写 ./data 下的清单与分片目录）
curl -sS -X POST 'http://localhost:8000/api/v1/objects/demo-archive-001/restripe' \
  -H 'Content-Type: application/json' -d '{"stripe_data_bytes": 65536}'
```

`bash scripts/restripe_demo.sh` 自动走一遍上述流程（含字节比对，结束时
恢复原宽度；`KEEP_LAYOUT=1` 可保留新宽度）。

注意：restripe 会改写 `./data`（新布局目录 + 原子替换 `manifest.json` +
删除旧布局）。要把演示数据恢复到仓库初始状态：
`python3 shard_source/seed.py --data-dir data --force && rm -rf data/objects/demo-archive-001/layouts`
（seed 是确定性的，恢复后文件与仓库版本逐字节一致；服务运行中时需先停止
或重启，因为 API 缓存内存清单）。

## 5. 分片源与故障注入

`shard_source/server.py`（FastAPI + 标准库 seed）：

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /manifest/{object_id}` | 清单 JSON |
| `GET /shards/{object_id}/{stripe}/{a\|b\|p}` | 原始片字节；响应头 `X-Fault-Injected` 标注故障 |
| `POST /faults` | 设置故障，body 见下 |
| `POST /faults/reset` | 清除全部故障 |
| `GET /faults` / `DELETE /faults/{oid}/{stripe}/{slice}` | 查看 / 删除 |

故障规格：

```bash
# 损坏：把响应中该片的第 0 字节 XOR 0xFF（磁盘文件不动，可重复演示）
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":1,"slice":"a","mode":"corrupt"}'

# 超时：服务端睡眠 8s（API 端默认 4s 超时，本地自测用 2s）
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":0,"slice":"b","mode":"timeout","sleep_ms":8000}'

# 其他模式：delay（延迟后正常返回）、error（HTTP 500）、ok（清除该目标故障）
curl -X POST http://localhost:8081/faults/reset
```

故障只存在于分片源内存中，重启即清空；注入 `corrupt` 只篡改 HTTP 响应，
不修改 `data/` 下的片文件。

## 6. Docker Compose 启动（推荐）

```bash
cd /workspace
docker compose up --build          # 前台启动；或：
docker compose up -d --build       # 后台启动
docker compose ps
```

镜像内分片源启动时会先执行 `seed.py`（清单已存在则跳过；`./data` 已随仓库
附带生成好的演示数据），两个服务都带 healthcheck，API 等分片源健康后才启动，
且启动时会重试拉取清单（默认 60 次）。`./data` 同时挂载进两个容器：分片源
按 `manifest.json` 的 `layout_dir` 提供分片，API 的 restripe 端点在其中暂存
新布局并原子替换清单。

端口可用环境变量覆盖：`API_PORT`、`SHARD_SOURCE_PORT`、`OBJECT_ID`、
`OBJECT_SIZE`、`STRIPE_DATA_BYTES`、`SHARD_TIMEOUT_SECONDS`。

跨条带演示请求（区间 `[65480, 65640)` 跨过 65536 条带边界，落在条带 0 的
`b` 尾 56 字节 + 条带 1 的 `a` 头 104 字节，且包含预埋标记
`<<<CROSS-STRIPE-MARKER@65536>>>`）：

```bash
# 一条跨条带读取
curl -sS -D - -o /tmp/cross.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=65480&length=160' \
  | grep -iE 'HTTP/|x-stripes-accessed|x-recovered'
cmp /tmp/cross.bin <(dd if=data/objects/demo-archive-001/object.bin bs=1 skip=65480 count=160 2>/dev/null) \
  && echo 'byte-identical'
```

完整演示脚本（基线 → 损坏单片恢复 → 超时单片恢复 → 两片致命故障整段拒绝
→ 清故障恢复，自动逐字节比对）：

```bash
bash scripts/demo.sh
# 或指定地址：
API_URL=http://localhost:8000 SOURCE_URL=http://localhost:8081 bash scripts/demo.sh
```

一键自测（59 项断言，覆盖单片恢复、条带内 a/b 边界双片、整段拒绝等）：

```bash
python3 scripts/selftest.py \
  --api http://localhost:8000 --source http://localhost:8081 \
  --original data/objects/demo-archive-001/object.bin
```

## 7. 无 Docker 环境的本地运行方式

本交付环境没有 Docker 守护进程，因此验证是用同一套 uvicorn 应用直接跑的
（依赖 `fastapi==0.165.0 uvicorn==0.55.0 httpx==0.29.0`，见各
`requirements.txt`）：

```bash
python3 shard_source/seed.py --data-dir data            # 已生成可跳过

# 终端 A：分片源
DATA_DIR=$PWD/data OBJECT_ID=demo-archive-001 \
  PYTHONPATH=shard_source python3 -m uvicorn server:app --host 127.0.0.1 --port 8081

# 终端 B：API（超时设 2s 便于快速演示超时恢复）
MANIFEST_URL=http://127.0.0.1:8081/manifest/demo-archive-001 \
SHARD_SOURCE_BASE_URL=http://127.0.0.1:8081 \
SHARD_TIMEOUT_SECONDS=2 DATA_DIR=$PWD/data PYTHONPATH=api \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 终端 C：测试与演示
PYTHONPATH=api python3 -m unittest discover -s tests -v
python3 scripts/selftest.py
bash scripts/demo.sh
bash scripts/restripe_demo.sh        # 调整前后读同一区间
python3 scripts/restripe_selftest.py # 并发切换 + 失败模式自测
```

或一键脚本 `bash scripts/local_check.sh`（基线全量验证）、
`bash scripts/restripe_local_check.sh`（restripe 专项：并发切换、失败注入、
kill -9 中断、重启持久化，结束后恢复数据），或用
`make local-check / make restripe-check`。

## 8. 目录结构

```
api/                     FastAPI 恢复服务
  Dockerfile  requirements.txt
  app/
    config.py            环境变量配置（含 restripe 限额与 DATA_DIR）
    stripe.py            XOR/哈希/区间-条带映射/切片（纯函数，可单测）
    manifest.py          清单模型、解析与结构校验
    source_client.py     带超时的 HTTP 分片客户端与错误分类
    recovery.py          取片→校验→XOR 还原→受阻判定
    layout_store.py      在读计数 + 提交门（切换等在途读结束）
    restripe.py          还原原文→重编码→暂存→原子换清单→清理
    main.py              路由、生命周期、响应头与错误体
shard_source/            本地故障注入分片源
  Dockerfile  requirements.txt
  seed.py                确定性生成对象/三片/清单（仅标准库）
  server.py              FastAPI 分片源 + /faults 控制面；按清单
                         layout_dir 解析当前布局目录
scripts/
  selftest.py            59 项端到端断言（恢复/拒绝/作用域/参数）
  restripe_selftest.py   restripe 端到端断言（并发切换/409/失败模式）
  demo.sh                跨条带演示脚本（含自动比对）
  restripe_demo.sh       调整前后读同一区间的演示（含自动比对）
  local_check.sh         无 Docker 一键全量验证（单测+selftest+demo）
  restripe_local_check.sh 无 Docker restripe 专项（含 kill -9 中断与重启）
tests/
  test_core.py           15 个条带编解码/区间映射单元测试
  test_restripe.py       23 个 restripe 单元测试（编码往返/暂存提交/
                         崩溃安全/读门并发/还原失败）
data/objects/demo-archive-001/  已生成的演示数据（可由 seed 重建）
docker-compose.yml       两服务 + 健康检查 + 共享数据卷 + 环境变量
Makefile
```

## 9. 验证记录（2026-12-02，本环境实跑）

* `python3 -m unittest discover -s tests`：**38/38 通过**（15 项原有条带
  编解码/区间映射 + 23 项 restripe：宽度校验、各几何下重编码往返、暂存/
  提交/清理、崩溃前提交保持旧布局、写失败安全、垃圾回收、读门并发与
  提交等待/超时、整对象还原与 XOR 恢复、受阻判定）。
* 本地以 uvicorn 同时启动 `shard-source:8081` 与 `api:8000`（API 片超时 2s，
  故障超时睡眠 8s），运行 `scripts/selftest.py`：**59/59 断言通过，退出码 0**，
  覆盖：
  * 无故障跨条带读 `[65480,160)` 与 `object.bin` 逐字节一致，
    `X-Stripes-Accessed: 0,1`，预埋标记可见；
  * 注入 `(stripe=1,slice=a)=corrupt`（恰为区间所需片）→ API 经
    `b XOR p` 还原 `a`、摘要核对通过，返回字节与原文一致，
    `X-Recovered-Stripes: 1`；
  * 注入 `(0,b)=timeout` → 超时被分类并触发还原，字节一致，
    `X-Recovered-Stripes: 0`，整请求耗时有界；
  * 条带内部跨越 `a/b` 分界的区间 `[32700,128)`（同时需要两片）：分别在
    `(0,a)=corrupt` 与 `(0,b)=timeout` 下均还原成功且字节一致；
  * 同时注入 `(1,a)=corrupt` 与 `(1,p)=timeout` → 条带 1 只剩可信 `b`，
    无法还原所需 `a`：接口返回 **502 `stripe_blocked`**，受阻条带=1，
    报告含 `a` 摘要不符与 `p` 超时明细，响应为 JSON 而非对象字节；
  * 同场景下只读条带 0 的小区间仍 200 且字节正确（条带隔离 / 只访问覆盖条带）；
  * 对未覆盖的条带 2 注入损坏不影响条带 0 读取；
  * 清除故障后恢复基线；416/422/404 参数与对象校验正确。
* `bash scripts/demo.sh`：5 个步骤全部成功，所有读取段与原对象
  `object[65480:65640]` 比对 `IDENTICAL`，第 4 步如预期打印 502 受阻 JSON。
* `python3 scripts/restripe_selftest.py`（65536→16384→4096）：**106/106
  断言通过**，覆盖：
  * 宽度校验：奇数/0/负数/字符串/缺省 → `422 invalid_stripe_width`；
    未知对象 → 404；同宽度 → `changed:false` 且布局不变；
  * **切换时并发读取**：8 个读线程在 restripe 提交前后持续读 6 个区间
    （含跨条带、a/b 分界、截断尾读），全部 200 且字节与原文一致，每次
    读取的 `X-Stripe-Data-Bytes` 与 `X-Stripes-Accessed` 自洽（单套布局），
    读线程同时观测到新旧两套宽度（切换真实发生）；并发的第二个
    restripe 请求被 `409 restripe_in_progress` 拒绝；
  * 切换后 `/meta` 与全部区间读取采用新宽度，字节与原文一致；
  * 原文不可还原（`(2,a)` 损坏 + `(2,p)` 超时）→ restripe 返回
    **502 `restripe_source_blocked`** 并指名受阻条带 2，健康条带读取与
    清单保持旧宽度；
  * 暂存路径被文件占用 → **500 `restripe_write_failed`**，读取与清单不变；
  * 单片可恢复故障（`(3,b)` 损坏）下 restripe 经 XOR 还原**照常成功**。
* `bash scripts/restripe_local_check.sh`（含重启与 kill -9）：
  * 重启两个服务后 `/meta` 与区间读取**保持新宽度**（清单落盘持久化，
    29/29 断言通过）；restripe 回 65536 后 10/10 断言通过；
  * restripe 暂存后、提交前 `kill -9` API：磁盘清单仍是旧宽度，重启后
    旧布局读取逐字节一致，残留暂存目录与未被引用的布局目录在启动时
    被自动清理；
  * 结束后 `seed --force` + 清理 `layouts/` 将 `data/` 恢复为与仓库
    逐字节一致（已用 `git show` 比对验证）。
* 服务日志无 traceback；超时断开后分片源与 API 均干净关闭；
  `docker-compose.yml` 通过 YAML 解析与服务/端口/依赖结构检查。

## 10. 已知限制与未完成事项

* **本构建环境没有 Docker / Docker Compose 守护进程**（也无 root 安装），
  因此未能实际执行 `docker compose build/up`；Dockerfile 与 compose 文件按
  标准写法交付，且两个应用已用完全相同的入口（`uvicorn app.main:app` /
  `uvicorn server:app`）和依赖在本地实跑验证（含 restripe 全流程）。在带
  Docker 的机器上 `docker compose up --build` 应可直接复现上述全部结果
  （容器内 API 默认片超时 4s，故障超时睡眠 30s/演示脚本显式 8s，仍会先
  超时并还原）。
* restripe 的"切换"以 `manifest.json` 的原子替换为界，但**替换与清理旧布局
  之间不是事务**：若在清理前断电，会留下不再被引用的旧布局目录（不影响
  正确性，启动时按清单回收 `layouts/` 下未被引用的目录；若旧布局是
  seed 生成的 `stripes/` 则不会被自动回收，需手工删除）。
* restripe 期间分片源按 `manifest.json` 逐请求解析布局目录，未做缓存；
  演示规模下开销可忽略，生产化应加 mtime 缓存或推送式失效。
* 清单通过 HTTP 明文获取，未做签名/固定摘要；生产化时应给 manifest 加
  签名或通过 `MANIFEST_SHA256` 之类的固定值校验清单本身。
* 当前为单对象演示配置（`OBJECT_ID`/`MANIFEST_URL` 指向一个对象）；
  多对象需要把清单加载改为按对象缓存与路由。
* 故障注入控制面与 restripe 端点均无鉴权，仅用于本地演示；不要直接暴露
  到公网。
* 未做负载/并发压测与大对象分块缓存；restripe 的原文还原在内存中拼装
  整个对象（演示对象 180 KB），超大对象需要流式重编码；区间请求实时取
  片，没有片级缓存。
