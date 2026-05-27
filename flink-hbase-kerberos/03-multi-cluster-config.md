# Flink SQL 连接多个 Kerberos HBase 集群

> 单集群配置请看 [02-single-cluster-config.md](./02-single-cluster-config.md)。

## 为什么不能依赖 classpath 上的 hbase-site.xml

把 `hbase-site.xml` 放 `$FLINK_HOME/conf/` 或 `lib/` 时,**所有** HBase connector 实例都会读到同一份配置 —— 这就锁死了集群信息(ZK quorum、znode、principal 等),无法在同一个作业里同时连多个集群。

**正确做法**:把每个集群独立的配置放到 DDL 的 `properties.*` 里,classpath 上不放(或只放跨集群通用的中性配置)。

## 方案对比速览

| 方案 | 适用场景 | 复杂度 | 推荐度 |
|---|---|---|---|
| 1. `properties.*` DDL 透传 | 多集群,**同 Kerberos Realm** | ⭐ | ⭐⭐⭐⭐⭐ |
| 2. `properties.hbase.config.resources` | 多集群,每个集群独立 xml 文件 | ⭐⭐ | ⭐⭐⭐⭐ |
| 3. 自定义 Catalog/Connector | 多集群 + **跨 Realm**,无信任 | ⭐⭐⭐⭐ | ⭐⭐⭐ |
| 4. 拆分多个 Flink Job | 跨 Realm 且无法改代码 | ⭐ | ⭐⭐ |

## 决策树

```text
你的多个 HBase 集群是同一个 Kerberos Realm 吗?
├── 是 → 用方案 1(properties.* DDL 透传)
└── 否 → 能让 KDC 配跨 Realm 信任吗?
        ├── 能 → 配上信任后用方案 1
        └── 不能 → 数据量大且延迟敏感?
                  ├── 是 → 用方案 3(自定义 connector)
                  └── 否 → 用方案 4(拆 Flink Job 通过 Kafka 中转)
```

## 核心原则:不要让 hbase-site.xml 污染 classpath

改成只放"中性配置"(只留 Kerberos 全局开关、加密类型这种全集群通用的内容),把 ZK、znode、主体名等**每个集群独立的**配置全部移到 DDL 的 `properties.*` 里。

```xml
<!-- $FLINK_HOME/conf/hbase-site.xml -->
<configuration>
  <!-- 只放跨集群通用项,具体 ZK / principal 留空,DDL 里覆盖 -->
  <property>
    <name>hbase.security.authentication</name>
    <value>kerberos</value>
  </property>
  <property>
    <name>hbase.rpc.protection</name>
    <value>authentication</value>
  </property>
</configuration>
```

或者**完全不放**,所有配置都在 DDL 里给。

## 方案 1:`properties.*` 透传(同 Realm 多集群)

Flink HBase connector 自 1.13 起支持 `properties.*` 前缀,会原样塞进 HBase 的 `Configuration` 对象,**每张表独立一份配置**,互不干扰。

```sql
-- 集群 A:UAT
CREATE TABLE hbase_uat (
    rowkey  STRING,
    cf      ROW<name STRING, age INT>,
    PRIMARY KEY (rowkey) NOT ENFORCED
) WITH (
    'connector' = 'hbase-2.2',
    'table-name' = 'ns1:user',
    'zookeeper.quorum' = 'uat001-node-ds.cdp.uat:2181,uat002-node-ds.cdp.uat:2181,uat003-node-ds.cdp.uat:2181',
    'zookeeper.znode.parent' = '/hbase',
    'properties.hbase.security.authentication'             = 'kerberos',
    'properties.hbase.master.kerberos.principal'           = 'hbase/_HOST@UAT.REALM',
    'properties.hbase.regionserver.kerberos.principal'     = 'hbase/_HOST@UAT.REALM',
    'properties.hbase.rpc.protection'                      = 'authentication',
    'properties.zookeeper.sasl.client'                     = 'true',
    'properties.zookeeper.sasl.client.username'            = 'zookeeper'
);

-- 集群 B:PROD
CREATE TABLE hbase_prod (
    rowkey  STRING,
    cf      ROW<name STRING, age INT>,
    PRIMARY KEY (rowkey) NOT ENFORCED
) WITH (
    'connector' = 'hbase-2.2',
    'table-name' = 'ns1:user',
    'zookeeper.quorum' = 'prd001-zk.prod:2181,prd002-zk.prod:2181,prd003-zk.prod:2181',
    'zookeeper.znode.parent' = '/hbase-secure',
    'properties.hbase.security.authentication'             = 'kerberos',
    'properties.hbase.master.kerberos.principal'           = 'hbase/_HOST@PROD.REALM',
    'properties.hbase.regionserver.kerberos.principal'     = 'hbase/_HOST@PROD.REALM',
    'properties.hbase.rpc.protection'                      = 'privacy'
);

-- 直接跨集群操作:A 读 B 写
INSERT INTO hbase_prod SELECT * FROM hbase_uat;
```

**前置条件**:Flink JM/TM 节点的 `/etc/hosts` 把所有集群的 ZK / Master / RegionServer 主机名都加上反向解析。

## 方案 2:每集群独立 xml,通过 `hbase.config.resources` 引用

如果已经从两个集群拷到了完整的 `hbase-site-*.xml`,不想拆开写到 DDL 里:

```bash
/opt/flink/conf/hbase/hbase-site-uat.xml
/opt/flink/conf/hbase/hbase-site-prod.xml
```

```sql
CREATE TABLE hbase_uat (...) WITH (
    'connector' = 'hbase-2.2',
    'table-name' = 'ns1:user',
    'zookeeper.quorum' = 'uat001-zk:2181',
    'zookeeper.znode.parent' = '/hbase',
    'properties.hbase.config.resources' = '/opt/flink/conf/hbase/hbase-site-uat.xml'
);

CREATE TABLE hbase_prod (...) WITH (
    'connector' = 'hbase-2.2',
    'table-name' = 'ns1:user',
    'zookeeper.quorum' = 'prd001-zk:2181',
    'zookeeper.znode.parent' = '/hbase-secure',
    'properties.hbase.config.resources' = '/opt/flink/conf/hbase/hbase-site-prod.xml'
);
```

> ⚠️ `hbase.config.resources` 在 Flink HBase connector 里的支持依版本而定。1.15+ 比较稳。1.13 建议用方案 1。

## 方案 3:Kerberos 跨 Realm 的真正难点

⚠️ **这是大多数人踩坑的地方。** 上面两种方案能搞定 ZK/HBase 的*配置*差异,但**不能搞定身份**:

- Flink 在 JVM 启动时通过 `security.kerberos.login.keytab` 登录 **一个** 用户进 UGI(`UserGroupInformation`)
- 这个用户只有一个 TGT,只能访问**有跨 Realm 信任**或者**同一 Realm**的集群
- ZK SASL 又是从 JAAS 文件的 `Client` section 读 keytab,**全 JVM 也只有一份**

### 3.1 让 KDC 管理员配置跨 Realm 信任(推荐)

在两个 KDC 间互信:

```bash
# 在 UAT KDC 添加
addprinc -randkey krbtgt/PROD.REALM@UAT.REALM
# 在 PROD KDC 添加
addprinc -randkey krbtgt/UAT.REALM@PROD.REALM
# 两边密码一致即可
```

之后只需要一个用户(如 `myuser@UAT.REALM`)就能访问两个集群,**回到方案 1 即可**。

### 3.2 同一用户在两个 Realm 里都有 principal,合并 keytab

```bash
ktutil
> rkt myuser_uat.keytab
> rkt myuser_prod.keytab
> wkt myuser_merged.keytab
> q

klist -kt myuser_merged.keytab
# 应该看到两个 principal:
# myuser@UAT.REALM
# myuser@PROD.REALM
```

`krb5.conf` 配置两个 realm:

```ini
[libdefaults]
    default_realm = UAT.REALM
    dns_lookup_realm = false
    dns_lookup_kdc = false

[realms]
    UAT.REALM = {
        kdc = uat-kdc.cdp.uat:88
        admin_server = uat-kdc.cdp.uat:749
    }
    PROD.REALM = {
        kdc = prod-kdc.prod:88
        admin_server = prod-kdc.prod:749
    }

[domain_realm]
    .cdp.uat = UAT.REALM
    .prod    = PROD.REALM
```

但**注意**:Flink 默认 UGI 只能拿一个 TGT,访问另一个 Realm 时仍会报错。这种方式必须配合方案 3.3。

### 3.3 自定义 Connector,每张表独立 UGI(终极方案)

继承 Flink HBase connector 的 `HBaseDynamicTableSource/Sink`,在创建 `Connection` 前包一层 `ugi.doAs()`:

```java
// 简化示意
public class MultiClusterHBaseTableSink extends HBase2DynamicTableSink {

    private final String keytabPath;
    private final String principal;
    private final String hbaseSiteXmlPath;

    @Override
    public Connection getConnection() throws IOException {
        Configuration conf = HBaseConfiguration.create();
        conf.addResource(new Path(this.hbaseSiteXmlPath));

        UserGroupInformation.setConfiguration(conf);
        UserGroupInformation ugi = UserGroupInformation
            .loginUserFromKeytabAndReturnUGI(principal, keytabPath);

        return ugi.doAs((PrivilegedExceptionAction<Connection>)
            () -> ConnectionFactory.createConnection(conf));
    }
}
```

DDL:

```sql
CREATE TABLE hbase_prod (...) WITH (
    'connector' = 'hbase-multi-cluster',         -- 自定义 connector
    'kerberos.keytab' = '/opt/keytabs/prod_user.keytab',
    'kerberos.principal' = 'prod_user@PROD.REALM',
    'hbase.config.path' = '/opt/conf/hbase-site-prod.xml'
);
```

**关键实现要点**:

1. ZK 客户端的 SASL 用 JAAS 而不是 UGI,需要在每次连接时通过系统属性 `java.security.auth.login.config` 临时切换 JAAS 文件,或用 `javax.security.auth.login.Configuration.setConfiguration()` 编程切换
2. 每个集群的 `Connection` 要缓存,避免每条数据都重新登录
3. JM 提交侧也要做对应处理(`createDynamicTableSink` 阶段就会触发一次连接)
4. JAAS 切换不是线程安全的,需要加锁或用 `ThreadLocal` 隔离

## 方案 4:跨 Realm 又不想写代码 → 拆 Flink Job

最简单粗暴:

- Job A 用 `myuser@UAT.REALM` 从 UAT HBase 读,写到 Kafka
- Job B 用 `myuser@PROD.REALM` 从 Kafka 读,写到 PROD HBase

每个 Flink Job 自己独立的 `flink-conf.yaml` + 独立的 keytab。**适合数据量不大、延迟不敏感的场景**。

## 配置避坑清单

| 坑 | 解决 |
|---|---|
| `Configuration` 缓存导致集群配置串了 | Flink HBase connector 内部会为每张表 new 一个 `Configuration`,这点不用担心。但**自己写代码时一定不要用全局静态 `Configuration`** |
| `hbase-site.xml` 在 classpath 里 → 所有表都被污染 | 删掉,或只留中性配置 |
| 两个集群 znode 不同(`/hbase` vs `/hbase-secure`)却没声明 | DDL 里**必须**写 `zookeeper.znode.parent` |
| 两个集群 ZK 主机名同名(都叫 `zk1`) | 改 `/etc/hosts`,或在 DDL 里用 IP + 显式声明 `zookeeper.server.principal` |
| ZK SASL 全 JVM 一份 → 不同 Realm 串号 | 走方案 3.3 自定义 connector,**或**确保两边 ZK 服务主体名相同(都是 `zookeeper`)且走 cross-realm 信任 |
| `_HOST` 替换出错 | 多集群有时 master/RS 主机名差异大,显式写 `properties.hbase.master.kerberos.principal=hbase/master.uat.cdp.uat@UAT.REALM` 而非 `_HOST` |
| 集群 A、B 都开了加密(`privacy`),但客户端 `hbase.rpc.protection` 不一致 | DDL 每张表独立设 `properties.hbase.rpc.protection` |

## 验证清单

按顺序验证,任何一步不通就先解决:

```bash
# 1. 两个集群的 ZK 主机正反向解析
nslookup uat001-node-ds.cdp.uat
nslookup prd001-zk.prod

# 2. keytab 里的 principal 与配置的一致
klist -kt myuser.keytab

# 3. 能 kinit 拿到 TGT
kinit -kt myuser.keytab myuser@UAT.REALM
klist

# 4. 能取到两个集群的 ZK service ticket(跨 Realm 信任配好后)
kvno zookeeper/uat001-node-ds.cdp.uat@UAT.REALM
kvno zookeeper/prd001-zk.prod@PROD.REALM

# 5. 用纯 Java 程序(02 文档第十节)依次连两个集群验证
```
