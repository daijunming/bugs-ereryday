# bugs-everyday

日常踩坑与排错笔记。每个目录是一个独立的问题域,内含完整的错误现象、根因分析与解决方案。

## 目录

| 主题 | 描述 |
|---|---|
| [flink-hbase-kerberos](./flink-hbase-kerberos/) | Flink SQL 连接 Kerberos 认证 HBase 集群的完整指南(含多集群方案) |

## 笔记规范

每个主题目录建议包含:

- `README.md` — 主题索引与速查
- `NN-xxx.md` — 按数字前缀排序的具体笔记
  - 优先以 **错误关键字** 命名(如 `01-error-LOOKING_UP_SERVER.md`),便于搜索
  - 配置/方案类用主题命名(如 `02-single-cluster-config.md`)

每篇笔记建议包含:

1. **现象** — 完整报错或可观察行为
2. **根因** — 一句话讲清楚到底哪里出问题
3. **解决** — 可复制的配置/命令
4. **避坑** — 容易二次踩坑的点
