# Flink SQL 连接 Kerberos HBase 集群

Flink SQL 在 Kerberos 安全集群下读写 HBase 的完整解决方案,含多集群场景。

## 文档索引

| 文档 | 内容 |
|---|---|
| [01-error-LOOKING_UP_SERVER.md](./01-error-LOOKING_UP_SERVER.md) | `Server not found in Kerberos database (7) - LOOKING_UP_SERVER` 错误的根因与解决 |
| [02-single-cluster-config.md](./02-single-cluster-config.md) | 单 HBase 集群的完整配置指南(依赖、配置文件、DDL、提交命令) |
| [03-multi-cluster-config.md](./03-multi-cluster-config.md) | 多 HBase 集群场景下的 4 种方案(同 Realm / 跨 Realm) |

## 速查:决策树

```
是不是只连一个 HBase 集群?
├── 是 → 看 02-single-cluster-config.md
└── 否 → 多个集群是同一个 Kerberos Realm 吗?
        ├── 是  → 03 方案 1(properties.* DDL 透传)
        └── 否  → 能配 KDC 跨 Realm 信任吗?
                  ├── 能   → 配上信任后用 03 方案 1
                  └── 不能 → 数据量大且延迟敏感?
                            ├── 是 → 03 方案 3(自定义 connector)
                            └── 否 → 03 方案 4(拆 Job + Kafka 中转)
```

## 速查:典型报错对照

| 报错关键字 | 跳转 |
|---|---|
| `Server not found in Kerberos database (7) - LOOKING_UP_SERVER` | [01](./01-error-LOOKING_UP_SERVER.md) |
| `KeeperErrorCode = AuthFailed for /hbase/hbaseid` | [01](./01-error-LOOKING_UP_SERVER.md) |
| `GSS initiate failed` | [01](./01-error-LOOKING_UP_SERVER.md) |
| `Failed to find any Kerberos tgt` | [02 §八](./02-single-cluster-config.md#八踩坑速查表) |
| `GSSException: Defective token detected` | [02 §八](./02-single-cluster-config.md#八踩坑速查表) |
| `Can't get Master address from ZooKeeper` | [02 §八](./02-single-cluster-config.md#八踩坑速查表) |

## 适用版本

- Flink 1.13 ~ 1.18(主要基于 1.13.3 验证)
- HBase 2.x(connector 名 `hbase-2.2`)
- Hadoop 2.x / 3.x

不同版本差异已在各文档中标注。
