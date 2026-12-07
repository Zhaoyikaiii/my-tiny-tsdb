# my-tiny-tsdb

一个使用 Go 实现的轻量级单机时序数据库（TSDB），整体架构参考 VictoriaMetrics，包含有序字节集 LSM-Tree（`mergeset`）、按日/全局倒排索引、按月分区列式存储、自适应时序压缩、PromQL 查询引擎以及兼容 Prometheus / VictoriaMetrics 的 HTTP 服务。

## 核心特性

- **极简依赖**：基于 Go 1.26 标准库实现，仅引入 `github.com/cespare/xxhash/v2` 与 `github.com/klauspost/compress`（Zstd）。
- **LSM-Tree 有序字节集（`mergeset`）**：内存/磁盘不可变分片、64KB 数据块切分与公共前缀压缩、原子清单文件（`parts.json`）持久化、后台合并与崩溃后孤立分片清理。
- **倒排索引（`storage.IndexDB`）**：基于 `mergeset` 实现 `MetricName <-> TSID` 双向映射、按日与全局倒排索引（支持 `=`、`!=`、`=~`、`!~` 及正则字面前缀提取优化），以及持久化逻辑删除（Tombstone）。
- **按月分区列式存储（`storage`）**：按自然月目录（`YYYY_MM`）路由写入，单块最多 8192 行，时间戳与采样值独立列存，支持后台异步刷盘、LSM 合并和按保留期自动清理过期月份分区。
- **自适应时序压缩（`encoding`）**：针对时间戳及十进制尾数对齐后的采样值自动选择 `const`、`delta_const`、`zstd`、`delta_zstd`、`delta2_zstd`、`nearest_delta_zstd`；无法精确十进制表示的值（如 `NaN`、`Inf`、`-0.0`）自动回退 `raw_zstd` 保证无损。
- **PromQL 查询引擎（`query`）**：内置词法/语法解析器与求值器，支持即时查询、区间查询、区间 Rollup（含 Counter 重启处理）、分组聚合、数学函数与二元运算。
- **兼容 Prometheus / VictoriaMetrics HTTP API（`server`）**：支持 Prometheus Exposition 文本与 JSON Lines 批量导入（含 `gzip` 解压）、查询、元数据检索、逻辑删线、健康检查和 `/metrics` 自监控指标。

## 架构概览

```text
                  HTTP API (server)
         /api/v1/import* | /api/v1/query* | /metrics
                 /                   \
                v                     v
     PromQL Engine (query)    Storage Engine (storage)
     Parser -> AST -> Eval    AddRows / Search / Delete
                                 /              \
                                v                v
                       IndexDB (mergeset)   Data Table (data/<YYYY_MM>)
                       Inverted Index LSM   Monthly Columnar Partitions
                                 \              /
                                  v            v
                         encoding (Delta/Decimal/Zstd)
                         fsutil   (flock / Atomic I/O)
```

### 目录结构

| 包路径 | 职责说明 |
| --- | --- |
| `cmd/tiny-tsdb` | 可执行程序入口，解析命令行参数并管理存储与 HTTP 服务优雅关闭 |
| `server` | 兼容 Prometheus / VictoriaMetrics 的 HTTP 路由、导入解析与 JSON 响应格式化 |
| `query` | PromQL 词法与语法解析、AST 构建以及 `EvalInstant` / `EvalRange` 求值引擎 |
| `storage` | `Storage` 引擎、倒排索引 `IndexDB`、标签过滤器、按月分区 `dataTable` 与列式分片管理 |
| `mergeset` | 通用有序字节集合 LSM-Tree 引擎，提供 `Seek` / 范围迭代、去重与后台合并 |
| `encoding` | VarInt、十进制浮点拆解、自适应 `int64`/`float64` 序列压缩与 `sync.Pool` 复用的 Zstd 封装 |
| `fsutil` | `flock.lock` 目录独占锁、临时文件+`fsync`+`rename` 原子写入与原子删除目录 |

### 磁盘数据布局

```text
<storageDataPath>/
├── flock.lock
├── indexdb/
│   ├── flock.lock
│   ├── parts.json
│   └── <part>/
│       ├── metadata.json
│       ├── metaindex.bin
│       ├── index.bin
│       ├── items.bin
│       └── lens.bin
└── data/
    └── <YYYY_MM>/
        ├── parts.json
        └── <part>/
            ├── metadata.json
            ├── metaindex.bin
            ├── index.bin
            ├── timestamps.bin
            └── values.bin
```

## 快速开始

### 环境要求

- Go 1.26 或更高版本

### 编译与启动

```bash
# 直接运行
go run ./cmd/tiny-tsdb

# 或编译后启动
go build -o tiny-tsdb ./cmd/tiny-tsdb
./tiny-tsdb -storageDataPath ./tiny-tsdb-data -httpListenAddr :8428 -retentionPeriod 30d
```

### 启动参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `-storageDataPath` | `./tiny-tsdb-data` | TSDB 数据持久化目录 |
| `-httpListenAddr` | `:8428` | HTTP 监听地址 |
| `-retentionPeriod` | `""`（永久保留） | 数据保留时长，支持 `ms`/`s`/`m`/`h`/`d`/`w`/`y` 及组合（如 `30d`、`720h`） |
| `-flushInterval` | `500ms` | 内存分片后台刷盘周期 |
| `-lookbackDelta` | `5m` | PromQL 即时查询最大回看窗口 |

### 写入与查询示例

1. **写入 Prometheus Exposition 文本**（时间戳支持秒或毫秒，省略时使用当前时间或 `?timestamp=` 参数）：

```bash
curl -X POST 'http://localhost:8428/api/v1/import/prometheus' --data-binary @- <<'EOF'
http_requests_total{service="api",status="200"} 100 1700000000000
http_requests_total{service="api",status="200"} 160 1700000060000
cpu_usage{host="node-1"} 42.5 1700000060000
EOF
```

2. **写入 JSON Lines 批量数据**（兼容 VictoriaMetrics `/api/v1/import`，支持 `Content-Encoding: gzip`）：

```bash
curl -X POST 'http://localhost:8428/api/v1/import' --data-binary @- <<'EOF'
{"metric":{"__name__":"memory_bytes","host":"node-1"},"values":[1024,2048],"timestamps":[1700000000000,1700000060000]}
EOF
```

3. **执行 PromQL 即时查询与区间查询**：

```bash
# 即时查询
curl -G 'http://localhost:8428/api/v1/query' \
  --data-urlencode 'query=rate(http_requests_total{service="api"}[5m])' \
  --data-urlencode 'time=1700000060'

# 区间查询
curl -G 'http://localhost:8428/api/v1/query_range' \
  --data-urlencode 'query=sum by (service) (rate(http_requests_total[5m]))' \
  --data-urlencode 'start=1700000000' \
  --data-urlencode 'end=1700000060' \
  --data-urlencode 'step=30s'
```

4. **元数据检索、删线与运维端点**：

```bash
# 查询匹配的时间线、标签名与标签值
curl -G 'http://localhost:8428/api/v1/series' --data-urlencode 'match[]=http_requests_total'
curl 'http://localhost:8428/api/v1/labels'
curl 'http://localhost:8428/api/v1/label/service/values'

# 逻辑删除指定时间线
curl -X POST 'http://localhost:8428/api/v1/admin/tsdb/delete_series' \
  --data-urlencode 'match[]=cpu_usage{host="node-1"}'

# 健康检查与内部指标
curl 'http://localhost:8428/health'
curl 'http://localhost:8428/metrics'
```

## HTTP API 列表

| 路径 | 方法 | 说明 |
| --- | --- | --- |
| `/api/v1/import/prometheus` | `POST` / `PUT` | 导入 Prometheus 文本格式，可选 `?timestamp=`，支持 `gzip` |
| `/api/v1/import` | `POST` / `PUT` | 导入 JSON Lines 批量采样数据，支持 `gzip` |
| `/api/v1/query` | `GET` / `POST` | PromQL 即时查询（参数：`query`、可选 `time`） |
| `/api/v1/query_range` | `GET` / `POST` | PromQL 区间查询（参数：`query`、`start`、`end`、`step`） |
| `/api/v1/series` | `GET` / `POST` | 按 `match[]` 和可选时间范围检索时间线列表 |
| `/api/v1/labels` | `GET` / `POST` | 查询标签名列表，支持 `match[]`、`start`、`end` |
| `/api/v1/label/{name}/values` | `GET` / `POST` | 查询指定标签的所有去重值 |
| `/api/v1/admin/tsdb/delete_series` | `POST` | 按 `match[]` 逻辑删除时间线，响应头 `X-Deleted-Series` 返回删除数 |
| `/health` | `GET` | 健康检查，返回 `200 OK` |
| `/metrics` | `GET` | 暴露写入行数、活跃分区、内存/磁盘分片与索引字节数等内部监控指标 |

## 支持的 PromQL 语法

- **时间线选择器**：支持指标名与标签匹配操作符 `=`、`!=`、`=~`、`!~`，以及区间向量 `[duration]`（单位支持 `ms`、`s`、`m`、`h`、`d`、`w`、`y` 及组合如 `1h30m`）。
- **区间 Rollup 函数**：`rate`、`irate`、`increase`、`delta`、`idelta`、`avg_over_time`、`sum_over_time`、`min_over_time`、`max_over_time`、`count_over_time`、`last_over_time`。
- **聚合运算**：`sum`、`avg`、`min`、`max`、`count`、`topk`、`bottomk`，支持前置或后置 `by (...)` / `without (...)` 分组。
- **数学与截断函数**：`abs`、`ceil`、`floor`、`round`、`clamp_min`、`clamp_max`。
- **运算符**：一元 `+` / `-`；二元算术 `+`、`-`、`*`、`/`、`%`；比较过滤 `==`、`!=`、`>`、`>=`、`<`、`<=`（支持标量-标量、向量-标量与同标签向量-向量匹配）。

## 作为 Go 库使用

```go
package main

import (
	"fmt"
	"log"
	"time"

	"my-tiny-tsdb/query"
	"my-tiny-tsdb/storage"
)

func main() {
	st, err := storage.OpenStorage("./tiny-tsdb-data", &storage.StorageOptions{
		RetentionPeriod: 30 * 24 * time.Hour,
		FlushInterval:   500 * time.Millisecond,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UTC()
	err = st.AddRows([]storage.MetricRow{
		{
			MetricName: storage.MetricName{
				MetricGroup: "cpu_usage",
				Tags:        []storage.Tag{{Key: "host", Value: "node-1"}},
			},
			Timestamp: now.UnixMilli(),
			Value:     63.2,
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	eng := query.NewEngine(st, 5*time.Minute)
	res, err := eng.EvalInstant(`avg by (host) (cpu_usage)`, now)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("result=%+v\n", res.Vector)
}
```

## 运行测试

```bash
# 运行全部单元测试
go test ./...

# 启用竞态检测
go test -race ./...
```
