# Flink SQL 连接单 Kerberos HBase 集群完整配置

适用版本:**Flink 1.13 ~ 1.18 + HBase 2.x**(以 1.13.3 为基准)。

> 多集群场景请看 [03-multi-cluster-config.md](./03-multi-cluster-config.md)。

## 一、前置准备

### 1. 从集群拷贝必备文件

放到 Flink 客户端固定目录,如 `/opt/flink/conf/kerberos/`:

| 文件 | 来源 | 作用 |
|---|---|---|
| `krb5.conf` | `/etc/krb5.conf` | KDC 地址、realm 配置 |
| `xxx.keytab` | KDC 管理员发放 | 用户身份凭证 |
| `hbase-site.xml` | HBase 集群 conf 目录 | HBase 客户端配置 |
| `core-site.xml` | Hadoop 集群 conf 目录 | HDFS / 安全配置 |
| `hdfs-site.xml`(可选) | Hadoop 集群 | HBase WAL/HFile 在 HDFS 时需要 |

### 2. 验证 keytab 可用

```bash
klist -kt /opt/flink/conf/kerberos/myuser.keytab
kinit -kt /opt/flink/conf/kerberos/myuser.keytab myuser@YOUR.REALM
klist        # 必须能看到 TGT
```

### 3. 验证主机名解析(关键!)

```bash
# ZK 主机正反向解析都要正常
nslookup uat001-node-ds.cdp.uat
nslookup 159.1.52.74      # 反查必须返回 uat003-node-ds.cdp.uat
```

不行就在 **Flink 所有 JM/TM 节点** 的 `/etc/hosts` 里加上 FQDN 映射。详见 [01-error-LOOKING_UP_SERVER.md](./01-error-LOOKING_UP_SERVER.md)。

## 二、依赖 JAR

放到 `$FLINK_HOME/lib/`(per-job 模式可以打进 fat jar):

```text
flink-sql-connector-hbase-2.2_2.12-1.13.3.jar      # Flink 官方 HBase connector
flink-shaded-hadoop-3-uber-3.x.x-x.x.jar           # 如果用 Hadoop 3
# 或者把 hadoop classpath 里的 jar 拷过来:
# hbase-shaded-client-2.x.x.jar 系列
```

## 三、`flink-conf.yaml` 关键配置

```yaml
# ===== Kerberos 登录 =====
security.kerberos.login.use-ticket-cache: false
security.kerberos.login.keytab: /opt/flink/conf/kerberos/myuser.keytab
security.kerberos.login.principal: myuser@YOUR.REALM

# 必须包含 Client(给 ZooKeeper 用),其它按需加
security.kerberos.login.contexts: Client,KafkaClient,RegistryClient

# ===== ZooKeeper SASL(给 HBase 客户端用)=====
zookeeper.sasl.disable: false
zookeeper.sasl.service-name: zookeeper
zookeeper.sasl.login-context-name: Client

# ===== JVM 参数 =====
env.java.opts: >-
  -Djava.security.krb5.conf=/opt/flink/conf/kerberos/krb5.conf
  -Dzookeeper.sasl.client=true
  -Dzookeeper.sasl.client.username=zookeeper
  -Dsun.security.krb5.debug=false
  -Dsun.security.jgss.debug=false
```

> **为什么必须有 `Client` context**:ZooKeeper 客户端硬编码读取 JAAS 文件里名为 `Client` 的 section。Flink 的 `security.kerberos.login.contexts` 会自动为列出的每个名字生成对应 JAAS section,所以这里必须包含 `Client`。

## 四、把 HBase 配置传给 Flink

### 推荐方式:放到 classpath

```bash
cp hbase-site.xml core-site.xml $FLINK_HOME/conf/
# 或
cp hbase-site.xml core-site.xml $FLINK_HOME/lib/

export HBASE_CONF_DIR=/opt/flink/conf/kerberos
export HADOOP_CONF_DIR=/opt/flink/conf/kerberos
```

> **注意**:如果你需要连**多个** HBase 集群,**不要**把 hbase-site.xml 放 classpath。请看 [03-multi-cluster-config.md](./03-multi-cluster-config.md)。

## 五、`hbase-site.xml` 必备配置

```xml
<configuration>
  <property>
    <name>hbase.zookeeper.quorum</name>
    <value>uat001-node-ds.cdp.uat,uat002-node-ds.cdp.uat,uat003-node-ds.cdp.uat</value>
  </property>
  <property>
    <name>hbase.zookeeper.property.clientPort</name>
    <value>2181</value>
  </property>
  <property>
    <name>zookeeper.znode.parent</name>
    <value>/hbase</value>
  </property>

  <!-- ===== Kerberos 关键配置 ===== -->
  <property>
    <name>hbase.security.authentication</name>
    <value>kerberos</value>
  </property>
  <property>
    <name>hbase.security.authorization</name>
    <value>true</value>
  </property>
  <property>
    <name>hbase.master.kerberos.principal</name>
    <value>hbase/_HOST@YOUR.REALM</value>
  </property>
  <property>
    <name>hbase.regionserver.kerberos.principal</name>
    <value>hbase/_HOST@YOUR.REALM</value>
  </property>
  <property>
    <name>hbase.rpc.protection</name>
    <value>authentication</value>
  </property>
</configuration>
```

`core-site.xml` 至少要有:

```xml
<configuration>
  <property>
    <name>hadoop.security.authentication</name>
    <value>kerberos</value>
  </property>
  <property>
    <name>hadoop.security.authorization</name>
    <value>true</value>
  </property>
</configuration>
```

## 六、Flink SQL DDL 示例

```sql
-- HBase Sink 表
CREATE TABLE hbase_sink (
    rowkey      STRING,
    cf1         ROW<name STRING, age INT>,
    cf2         ROW<addr STRING, phone STRING>,
    PRIMARY KEY (rowkey) NOT ENFORCED
) WITH (
    'connector' = 'hbase-2.2',
    'table-name' = 'ns1:user_info',
    'zookeeper.quorum' = 'uat001-node-ds.cdp.uat:2181,uat002-node-ds.cdp.uat:2181,uat003-node-ds.cdp.uat:2181',
    'zookeeper.znode.parent' = '/hbase',

    -- 通过 properties.* 透传 HBase 配置(不依赖 classpath 的 hbase-site.xml)
    'properties.hbase.security.authentication' = 'kerberos',
    'properties.hbase.master.kerberos.principal' = 'hbase/_HOST@YOUR.REALM',
    'properties.hbase.regionserver.kerberos.principal' = 'hbase/_HOST@YOUR.REALM',
    'properties.hbase.rpc.protection' = 'authentication',

    'sink.buffer-flush.max-size' = '2mb',
    'sink.buffer-flush.max-rows' = '1000',
    'sink.buffer-flush.interval' = '2s'
);

-- HBase Source / 维表
CREATE TABLE hbase_dim (
    rowkey  STRING,
    cf1     ROW<name STRING, age INT>,
    PRIMARY KEY (rowkey) NOT ENFORCED
) WITH (
    'connector' = 'hbase-2.2',
    'table-name' = 'ns1:user_info',
    'zookeeper.quorum' = 'uat001-node-ds.cdp.uat:2181,uat002-node-ds.cdp.uat:2181,uat003-node-ds.cdp.uat:2181',
    'zookeeper.znode.parent' = '/hbase',
    'lookup.cache.max-rows' = '10000',
    'lookup.cache.ttl' = '10min',
    'properties.hbase.security.authentication' = 'kerberos',
    'properties.hbase.master.kerberos.principal' = 'hbase/_HOST@YOUR.REALM',
    'properties.hbase.regionserver.kerberos.principal' = 'hbase/_HOST@YOUR.REALM'
);
```

## 七、提交作业

### Yarn per-job

```bash
$FLINK_HOME/bin/flink run \
  -m yarn-cluster \
  -ynm hbase-job \
  -yjm 1024 -ytm 2048 \
  -yD security.kerberos.login.keytab=/opt/flink/conf/kerberos/myuser.keytab \
  -yD security.kerberos.login.principal=myuser@YOUR.REALM \
  -yD security.kerberos.login.contexts=Client,KafkaClient \
  -c com.example.MyJob \
  /path/to/my-job.jar
```

### SQL Client

```bash
export HBASE_CONF_DIR=/opt/flink/conf/kerberos
export HADOOP_CONF_DIR=/opt/flink/conf/kerberos

# use-ticket-cache=true 时先 kinit
kinit -kt /opt/flink/conf/kerberos/myuser.keytab myuser@YOUR.REALM

$FLINK_HOME/bin/sql-client.sh embedded
```

## 八、踩坑速查表

| 报错 | 真正原因 | 解决 |
|---|---|---|
| `Server not found in Kerberos database (7) - LOOKING_UP_SERVER` | 客户端拼出的 server principal 在 KDC 找不到,通常是 DNS 反查不一致 | 配 `/etc/hosts`,详见 [01](./01-error-LOOKING_UP_SERVER.md) |
| `KeeperErrorCode = AuthFailed for /hbase/hbaseid` | 上面的延伸,ZK SASL 认证失败 | 同上 |
| `No valid credentials provided ... Failed to find any Kerberos tgt` | TM 节点没拿到 TGT | 检查 `security.kerberos.login.keytab` 路径在 **TM 节点**也存在;keytab 是否可读 |
| `GSSException: Defective token detected` | 加密类型不匹配 | `klist -e xxx.keytab` 查加密类型,在 `krb5.conf` 的 `permitted_enctypes` 加上 |
| `Login failure for ... from keytab ...: Unable to obtain password from user` | keytab 里的 principal 和配置的不一致 | `klist -kt` 看 keytab 实际 principal,改 `security.kerberos.login.principal` |
| `Can't get Master address from ZooKeeper` | ZK 通了但 HBase znode 不对 | 检查 `zookeeper.znode.parent`,集群可能用 `/hbase-secure` |
| 卡住不报错,60s 后超时 | DNS 反查超时 | 同样配 hosts |
| `javax.security.auth.login.LoginException: Unable to obtain Principal Name` | JAAS Client section 没生成 | `security.kerberos.login.contexts` 必须包含 `Client` |

## 九、调试技巧

**临时打开全部 Kerberos 日志**(在 `flink-conf.yaml` 的 `env.java.opts`):

```properties
-Dsun.security.krb5.debug=true
-Dsun.security.jgss.debug=true
-Dsun.security.spnego.debug=true
-Djava.security.debug=gssloginconfig,configfile,configparser,logincontext
```

重跑后日志中会出现:

```text
>>> KrbKdcReq send: kdc=... TCP:88, timeout=30000
Found ticket for myuser@YOUR.REALM to go to krbtgt/YOUR.REALM@YOUR.REALM
... requesting service ticket for zookeeper/uat003-node-ds.cdp.uat@YOUR.REALM
```

看 `for go to xxx` / `requesting service ticket for xxx` 后面的 service principal,与 ZK 集群 keytab 里的 principal 对一下,**99% 的问题在这里能定位**。

## 十、最小验证程序(强烈建议先跑)

写一个不依赖 Flink 的纯 Java 类直连 HBase。如果它都跑不通,Flink 一定也不行,但报错更直接。

```java
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.security.UserGroupInformation;

public class HBaseKerberosCheck {
    public static void main(String[] args) throws Exception {
        System.setProperty("java.security.krb5.conf", "/opt/flink/conf/kerberos/krb5.conf");
        System.setProperty("sun.security.krb5.debug", "true");

        Configuration conf = HBaseConfiguration.create();
        conf.addResource(new org.apache.hadoop.fs.Path("/opt/flink/conf/kerberos/hbase-site.xml"));
        conf.addResource(new org.apache.hadoop.fs.Path("/opt/flink/conf/kerberos/core-site.xml"));
        conf.set("hadoop.security.authentication", "kerberos");

        UserGroupInformation.setConfiguration(conf);
        UserGroupInformation.loginUserFromKeytab(
                "myuser@YOUR.REALM",
                "/opt/flink/conf/kerberos/myuser.keytab");

        try (Connection conn = ConnectionFactory.createConnection(conf);
             Admin admin = conn.getAdmin()) {
            for (TableName t : admin.listTableNames()) {
                System.out.println(t.getNameAsString());
            }
        }
    }
}
```

跑起来能列出表名,说明环境完全 OK,问题在 Flink 配置;跑不起来则按报错信息逐一排查。
