# 错误:Server not found in Kerberos database (7) - LOOKING_UP_SERVER

## 现象

Flink SQL 作业连接 Kerberos 认证的 HBase,日志中出现:

```text
INFO  org.apache.zookeeper.ZooKeeper  - Initiating client connection,
      connectString=uat002-node-ds.cdp.uat:2181,uat001-node-ds.cdp.uat:2181,uat003-node-ds.cdp.uat:2181
      sessionTimeout=90000
INFO  org.apache.zookeeper.client.ZooKeeperSaslClient  - Client will use GSSAPI as SASL mechanism.
INFO  org.apache.zookeeper.ClientCnxn  - Opening socket connection to server
      uat003-node-ds.cdp.uat/159.1.52.74:2181. Will attempt to SASL-authenticate using Login Context section 'Client'
INFO  org.apache.zookeeper.ClientCnxn  - Socket connection established ... initiating session
INFO  org.apache.zookeeper.ClientCnxn  - Session establishment complete on server ...

ERROR org.apache.zookeeper.client.ZooKeeperSaslClient  - An error: 
      (java.security.PrivilegedActionException: javax.security.sasl.SaslException: 
       GSS initiate failed [Caused by GSSException: No valid credentials provided 
       (Mechanism level: Server not found in Kerberos database (7) - LOOKING_UP_SERVER)]) 
      occurred when evaluating Zookeeper Quorum Member's received SASL token. 
      Zookeeper Client will go to AUTH_FAILED state.

ERROR org.apache.zookeeper.ClientCnxn  - SASL authentication with Zookeeper Quorum member failed: ...

WARN  org.apache.hadoop.hbase.client.ConnectionImplementation  - Retrieve cluster id failed
java.util.concurrent.ExecutionException: 
      org.apache.zookeeper.KeeperException$AuthFailedException: 
      KeeperErrorCode = AuthFailed for /hbase/hbaseid
```

## 关键观察

- **Socket 连接成功**(`Socket connection established`)
- **ZooKeeper Session 建立成功**(`Session establishment complete`)
- **失败发生在 SASL 认证阶段**
- 后续 HBase 客户端读 `/hbase/hbaseid` 节点时被 ZK 拒绝,因为前面 SASL 已经失败

## 根因

ZooKeeper 客户端用 GSSAPI 向 ZK 服务端做 SASL 认证时,**在 KDC 中找不到对应的 ZooKeeper 服务主体(server principal)**。

ZK 客户端默认会按以下规则拼出要请求的 server principal:

```
{zookeeper.sasl.client.username}/{反向解析得到的 server hostname}@{REALM}
```

例如:

```
zookeeper/uat003-node-ds.cdp.uat@YOUR.REALM
```

只要 **拼出来的字符串** 与 KDC 里实际注册的 principal 不一致,就会报 `LOOKING_UP_SERVER`。

## 五种常见原因

### 1. DNS 反向解析不一致(最常见)

客户端用 IP 连 ZK,然后做反向解析拿到错误的 hostname,比如拿到的是 `uat003-node-ds` 而 KDC 里注册的是 `uat003-node-ds.cdp.uat`。

**排查:**

```bash
# 三台 ZK 主机都要正反向解析正常
nslookup uat001-node-ds.cdp.uat
nslookup uat002-node-ds.cdp.uat
nslookup uat003-node-ds.cdp.uat
nslookup 159.1.52.74      # 反查必须返回 uat003-node-ds.cdp.uat
```

**解决:** 在 Flink **所有 JM/TM 节点** 的 `/etc/hosts` 加上完整的 FQDN 映射。

### 2. `zookeeper.sasl.client.username` 与 ZK 服务端不一致

ZK 服务端实际可能用的不是 `zookeeper` 而是别的 primary(罕见),或者客户端这边设置错了。

**解决:**

```properties
-Dzookeeper.sasl.client.username=zookeeper
```

### 3. KDC 里没有对应的 service principal

运维侧的问题。

**排查:**

```bash
kadmin.local -q "list_principals zookeeper/*"
# 应该看到三台 ZK 主机的 principal
# zookeeper/uat001-node-ds.cdp.uat@YOUR.REALM
# zookeeper/uat002-node-ds.cdp.uat@YOUR.REALM
# zookeeper/uat003-node-ds.cdp.uat@YOUR.REALM
```

### 4. Realm 配置错误

`/etc/krb5.conf` 的 `default_realm` 错了,或 `[domain_realm]` 没把 `.cdp.uat` 域名映射到正确 Realm。

**排查与解决:**

```ini
[libdefaults]
    default_realm = YOUR.REALM

[domain_realm]
    .cdp.uat = YOUR.REALM
    cdp.uat  = YOUR.REALM
```

### 5. Flink JAAS 没有 `Client` context

ZK 客户端硬编码读取名为 `Client` 的 JAAS section。Flink 必须在 `security.kerberos.login.contexts` 里包含 `Client`,否则 ZK 拿不到 TGT(报错可能不同,但症状类似)。

```yaml
security.kerberos.login.contexts: Client,KafkaClient
```

## 终极定位手段:开 Kerberos debug 日志

在 `flink-conf.yaml` 的 `env.java.opts` 加:

```properties
-Dsun.security.krb5.debug=true
-Dsun.security.jgss.debug=true
-Djava.security.debug=gssloginconfig,configfile,configparser,logincontext
```

重跑作业,日志里会出现:

```text
Found ticket for myuser@YOUR.REALM to go to krbtgt/YOUR.REALM@YOUR.REALM ...
KrbAsReq creating message
>>> KrbKdcReq send: kdc=...
Service ticket not found in the subject
... requesting service ticket for zookeeper/uat003-node-ds.cdp.uat@YOUR.REALM
```

**看 `requesting service ticket for ...` 后面的字符串** —— 这就是 ZK 客户端实际去 KDC 找的 service principal。

99% 的情况下,把这个字符串和 `kadmin.local -q "list_principals"` 的输出比对一下,就能立刻定位是 hostname 错了、Realm 错了,还是 KDC 里确实没注册。

## 修复后验证

```bash
# 1. 在 Flink TM 节点验证 keytab 能拿到 TGT
kinit -kt /opt/keytabs/myuser.keytab myuser@YOUR.REALM
klist

# 2. 验证能拿到 ZK service ticket(主动去 KDC 取)
kvno zookeeper/uat001-node-ds.cdp.uat@YOUR.REALM
# 成功输出: zookeeper/uat001-node-ds.cdp.uat@YOUR.REALM: kvno = 2

# 3. 重新提交 Flink 作业
```

## 相关文档

- [02-single-cluster-config.md](./02-single-cluster-config.md) — 单集群完整配置
- [03-multi-cluster-config.md](./03-multi-cluster-config.md) — 多集群方案
