# Flink 生产部署与配置详解
> 本文档覆盖 prom-gw 配套 Flink 集群的生产环境完整部署,包括集群搭建、JM HA、TM 配置、作业提交管理、Checkpoint/Savepoint、监控告警和运维操作。
>
> Flink 作业的开发实现见 **Flink 消费 Kafka 写入 StarRocks 开发指南**(见 §6),本文档聚焦**集群部署与运维**。
>
> 配套文档:**Kafka 生产部署**(见 §2)、**生产部署指南**(见 §1)、**压力测试指南**(见 §8)、**故障剧本**(见 §11)


---

## 1. 部署架构

### 1.1 单机房标准拓扑

每机房部署 JM×2(1 Active + 1 Standby)+ TM×2~6,Flink 作业消费本城 Kafka,跨城写北京 StarRocks:

```
机房 (深圳)
┌──────────────────────────────────────────────────────────┐
│                                                          │
│  ┌─────────────┐         ┌─────────────┐                │
│  │ JM-1 (Active)│ ← HA → │ JM-2 (Standby)│               │
│  │ 10.0.1.31    │  ZK    │ 10.0.1.32    │                │
│  └──────┬───────┘         └──────┬───────┘                │
│         │                        │                        │
│  ┌──────┴────────────────────────┴──────┐                │
│  │            ZK Quorum × 3             │                │
│  │      10.0.1.41 / 42 / 43             │                │
│  └──────────────────────────────────────┘                │
│         │                                                │
│  ┌──────┼──────────────────────────┐                    │
│  │     │                          │                    │
│  ▼     ▼                          ▼                    │
│ TM-1  TM-2        ...          TM-6                    │
│ 16C/32G            16C/32G            16C/32G           │
│ 4 slot             4 slot             4 slot             │
│                                                          │
│  消费 → Kafka (本城 9094)                                 │
│  写入 → StarRocks (北京 FE VIP:8030)    ──跨城专线──→    │
│                                                          │
└──────────────────────────────────────────────────────────┘
```

### 1.2 资源规划

| 角色 | 规格 | 数量 | 说明 |
|---|---|---|---|
| JobManager | 8C/16G/200G | 2 | 1 Active + 1 Standby |
| TaskManager | 16C/32G/500G SSD | 2-6 | 每 TM 4 slot,按 series 数扩展 |
| ZooKeeper | 4C/8G/100G | 3 | JM HA 依赖,可与 Kafka 共用 |

### 1.3 端口规划

| 端口 | 组件 | 用途 | 暴露范围 |
|---|---|---|---|
| 8081 | JobManager Web UI | 作业管理界面 | 运维网段 |
| 6123 | JobManager RPC | TM ↔ JM 通信 | Flink 内部 |
| 6124 | JobManager Blob Server | JAR 分发 | Flink 内部 |
| 9999 | Metrics | Prometheus 抓取 | Prometheus 网段 |
| 2181 | ZooKeeper | JM HA 选主 | Flink 内部 |

---

## 2. 前置准备

### 2.1 操作系统

```bash
# CentOS / RHEL 8+ 或 Ubuntu / Debian 22+
# 所有 JM / TM 节点执行
```

### 2.2 JDK 17 安装

```bash
# CentOS / RHEL
sudo yum install -y java-17-openjdk java-17-openjdk-devel
# Ubuntu / Debian
sudo apt install -y openjdk-17-jdk

java -version   # 期望: openjdk version "17.x.x"
```

### 2.3 创建 Flink 目录

```bash
# bdops 用户(uid 6000)已由基础环境预先创建,所有组件统一使用 bdops 部署
sudo mkdir -p /appdata/flink /appdata/flink/checkpoints /appdata/flink/savepoints /applog/flink
sudo chown -R bdops:bdops /appdata/flink /applog/flink
```

### 2.4 内核参数调优

**`/etc/sysctl.d/99-flink.conf`**:

```ini
# 内存
vm.swappiness=10                        # Flink 用堆外内存,适度使用 swap
vm.max_map_count=262144                 # RocksDB 需要
vm.overcommit_memory=1                  # 允许内存超分

# 网络
net.core.somaxconn=4096
net.ipv4.tcp_max_syn_backlog=4096
net.ipv4.ip_local_port_range=10000 65535

# 文件句柄
fs.file-max=1000000
```

```bash
sudo sysctl --system
```

**`/etc/security/limits.d/flink.conf`**:

```
flink  soft  nofile  100000
flink  hard  nofile  100000
flink  soft  nproc   100000
flink  hard  nproc   100000
```

### 2.5 SSH 免密(JM 到 TM)

```bash
# JM 节点上生成密钥
ssh-keygen -t rsa -b 4096

# 分发到所有 TM 节点
for host in tm-1 tm-2 tm-3 tm-4 tm-5 tm-6 jm-2; do
    ssh-copy-id flink@${host}
done
```

### 2.6 下载并安装 Flink

```bash
cd /opt
sudo wget https://archive.apache.org/dist/flink/flink-1.19.2/flink-1.19.2-bin-scala_2.12.tgz
sudo tar -xzf flink-1.19.2-bin-scala_2.12.tgz
sudo ln -s flink-1.19.2 flink
sudo chown -R bdops:bdops /appdata/flink
ls /appdata/flink/bin/flink   # 确认解压成功
```

### 2.7 安装 Hadoop(可选,仅 Checkpoint/Savepoint 用 HDFS 时)

```bash
# 如果 Checkpoint 用本地文件系统(小规模)或 NFS,可跳过 Hadoop
# 如果用 HDFS(推荐,大规模生产):
# 安装 Hadoop 3.3+ 并配置 HDFS,见 Hadoop 官方文档
```

### 2.8 安装 S3 文件系统插件(可选,Checkpoint 用 S3/MinIO 时)

如果使用 S3、MinIO、华为 OceanStor Pacific 或其他 S3 兼容对象存储作为 Checkpoint/Savepoint 后端,
必须安装 Flink S3 文件系统插件,否则 checkpoint 时会报 `UnsupportedFileSystemSchemeException: scheme 's3'`。
华为 Pacific 的完整接入步骤(存储侧准备、path-style、证书、配置下发)见 §2.9。

**推荐插件**:`flink-s3-fs-hadoop`(兼容性最好,Flink 1.19 版本自带,是一个 fat jar 已包含 Hadoop S3A + AWS SDK 全部依赖)

**本仓库已预置 S3 插件 JAR**,位于 `deploy/flink/plugins/` 目录:

```
deploy/flink/plugins/
├── s3-fs-hadoop/
│   └── flink-s3-fs-hadoop-1.19.2.jar   # 30MB,已 shaded hadoop-aws + aws-java-sdk
└── s3-fs-presto/
    └── flink-s3-fs-presto-1.19.2.jar   # 93MB,备选实现
```

```bash
cd /appdata/flink
mkdir -p plugins/s3-fs-hadoop

# 方法 A:从仓库 deploy 目录本地安装(推荐,与 Flink 版本严格对应)
cp /path/to/prom-gw/deploy/flink/plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.19.2.jar \
   /appdata/flink/plugins/s3-fs-hadoop/

# 方法 B:从 Maven Central 下载
wget https://repo1.maven.org/maven2/org/apache/flink/flink-s3-fs-hadoop/1.19.2/flink-s3-fs-hadoop-1.19.2.jar \
  -O plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.19.2.jar

# 方法 C:如果使用 presto 实现(备选,性能略优但兼容性稍差)
# mkdir -p plugins/s3-fs-presto
# cp /path/to/prom-gw/deploy/flink/plugins/s3-fs-presto/flink-s3-fs-presto-1.19.2.jar \
#    /appdata/flink/plugins/s3-fs-presto/

# 验证插件目录结构(Flink 插件必须放在 plugins/<plugin-name>/ 子目录下)
ls plugins/s3-fs-hadoop/
# 期望:flink-s3-fs-hadoop-1.19.2.jar

# 验证 JAR 是 fat jar(已包含 hadoop-aws + aws-java-sdk 依赖)
jar tf plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.19.2.jar | grep "com/amazonaws/services/s3/S3.class"
# 期望有输出,证明 AWS SDK 已打包

# 分发到所有节点
for host in jm-2 tm-1 tm-2 tm-3 tm-4 tm-5 tm-6; do
    rsync -avz /appdata/flink/plugins/ flink@${host}:/appdata/flink/plugins/
done
```

> ⚠️ **关键**:Flink 的插件加载机制要求每个插件放在独立子目录中(`plugins/<plugin-name>/`),
> 且目录名不能与其他插件冲突。把 JAR 直接丢在 `plugins/` 根目录下不会被加载。

> ⚠️ **版本严格对应**:S3 插件版本必须与 Flink 主程序版本完全一致。Flink 1.19.2 不能混用 1.19.1
> 或 1.20.x 的 S3 插件 JAR,否则会因类加载器隔离导致 `NoSuchMethodError` 或 `ClassNotFoundException`。

**S3 Hadoop 插件 vs Presto 插件对比**:

| 维度 | flink-s3-fs-hadoop(推荐) | flink-s3-fs-presto |
|---|---|---|
| 实现 | 基于 Hadoop S3A | 基于 Presto Hive Connector |
| fat jar 大小 | 30MB | 93MB |
| 依赖 | shaded 了 hadoop-aws + aws-java-sdk | shaded 了 presto 全套 + aws-java-sdk v2 |
| MinIO 兼容 | 完美支持 | 需要配置 s3.path-style-access=true |
| 性能 | 标准 | Presto 直连协议略快 |
| 凭证方式 | s3.access-key / s3.secret-key / s3.aws.credentials.provider | s3.access-key-id / s3.secret-key / s3.credentials-provider |
| Flink 配置前缀 | `s3.*` | `s3.*`(同前缀,但 provider 类名不同) |

**S3 Checkpoint vs HDFS vs 本地文件系统对比**:

| 维度 | S3 / MinIO | HDFS | 本地文件系统 |
|---|---|---|---|
| 部署复杂度 | 低(仅需装插件) | 高(NameNode/DataNode 集群) | 最低(无需额外组件) |
| 成本 | 低(对象存储按需付费) | 中(需服务器集群) | 低但需共享存储 |
| 跨机房容灾 | 原生支持(多区域 bucket 复制) | 需额外配置 HA | 不支持(单机/单机柜) |
| Checkpoint 恢复速度 | 中(网络带宽瓶颈) | 快(高带宽) | 最快(本地磁盘) |
| 适用规模 | 任意,尤其大规模生产 | 大规模生产(有 Hadoop 运维能力) | 本地开发 / 小规模测试 |

### 2.9 华为 OceanStor Pacific 对象存储接入(standalone Checkpoint 后端)

华为 OceanStor Pacific(太平洋)分布式存储通过对象服务提供 S3 兼容接口,可直接作为
standalone 集群的 Checkpoint / Savepoint / HA storageDir 后端。Flink 侧仍使用 §2.8 的
`flink-s3-fs-hadoop` 插件直连,**不需要**安装 Hadoop、OBS 客户端,也不需要挂载文件系统。

> 若使用华为云 OBS(而非本地 Pacific 集群):endpoint 换成 `https://obs.<region>.myhuaweicloud.com`,
> 其余配置项完全一致。

#### 2.9.1 存储侧准备

| 步骤 | 操作 | 说明 |
|---|---|---|
| 1 | 创建对象用户并生成 AK/SK | Flink 使用该 AK/SK 直连 S3 接口 |
| 2 | 创建桶 `flink-checkpoints` | 建议 Checkpoint/Savepoint 单独用一个桶 |
| 3 | 桶策略授权 | 至少 `ListBucket`、`GetBucketLocation`、`PutObject`、`GetObject`、`DeleteObject`、`AbortMultipartUpload` |
| 4 | 记录对象服务 endpoint | 形如 `https://<Pacific 对象服务 VIP>:<端口>` |
| 5 | 放通网络 | **JM 和所有 TM** 到 endpoint 端口的 TCP 连通(通常 443) |

#### 2.9.2 两个硬性要求

1. **必须 path-style**:Pacific 不提供 `<bucket>.<endpoint>` 的泛域名解析,必须使用
   `https://<endpoint>/<bucket>/<key>` 形式,否则会报
   `UnknownHostException: flink-checkpoints.<endpoint>`。
2. **必须显式指定 region**:不配置时 Hadoop S3A 建连后会先发 `GetBucketLocation` 探测区域
   (`getBucketRegion`)。Pacific 没有标准 AWS region 语义,该探测可能返回异常值或直接失败,
   表现为初始化阶段报错、checkpoint 无法启动。配置任意非空的 `s3.endpoint.region` 即可跳过探测。

#### 2.9.3 连通性与权限自检(在 JM 节点执行)

接入 Flink 之前,先用 `curl` + `aws cli` 把网络和权限单独验证掉(AK/SK 通过
`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 环境变量或 `aws configure` 提供):

```bash
# 1. 端口连通(endpoint 是自签证书时用 -k)
curl -sk -o /dev/null -w "%{http_code}\n" https://10.0.8.10:8443

# 2. 验证 AK/SK + path-style + 桶权限(不依赖 Flink)
#    自签证书场景给 aws cli 追加 --no-verify-ssl
aws --endpoint-url https://10.0.8.10:8443 s3 ls s3://flink-checkpoints/
aws --endpoint-url https://10.0.8.10:8443 s3 cp /etc/hostname s3://flink-checkpoints/_probe
aws --endpoint-url https://10.0.8.10:8443 s3 rm s3://flink-checkpoints/_probe
```

> 第 2 步失败时先在存储侧 / 网络侧解决,不要直接去调 Flink 配置。

#### 2.9.4 自签证书(HTTPS 场景)

Pacific 对象接口通常使用自签或私有 CA 证书。Flink 不支持跳过证书校验,必须把 CA 导入
JM/TM 所用 JDK 的 truststore:

```bash
# 生成 truststore(只需执行一次,然后在所有节点分发)
keytool -importcert -noprompt -alias pacific-ca \
  -file /path/to/pacific-ca.crt \
  -keystore /appdata/flink/conf/pacific-truststore.jks \
  -storepass changeit

# 分发给所有节点
for host in jm-2 tm-1 tm-2 tm-3 tm-4 tm-5 tm-6; do
    rsync -avz /appdata/flink/conf/pacific-truststore.jks flink@${host}:/appdata/flink/conf/
done
```

在 §5.1 的 `env.java.opts.all` 末尾追加两行:

```yaml
  -Djavax.net.ssl.trustStore=/appdata/flink/conf/pacific-truststore.jks
  -Djavax.net.ssl.trustStorePassword=changeit
```

#### 2.9.5 配置下发与重启(standalone 关键步骤)

```bash
# 1. 按 §5.1 "华为 OceanStor Pacific" 段补齐 flink-conf.yaml
vi /appdata/flink/conf/flink-conf.yaml

# 2. 分发配置和 S3 插件到所有节点(standalone 集群 JM/TM 必须完全一致)
for host in jm-2 tm-1 tm-2 tm-3 tm-4 tm-5 tm-6; do
    rsync -avz /appdata/flink/conf/flink-conf.yaml flink@${host}:/appdata/flink/conf/
    rsync -avz /appdata/flink/plugins/ flink@${host}:/appdata/flink/plugins/
done

# 3. 必须重启整个集群(flink-conf.yaml 只在进程启动时加载一次)
/appdata/flink/bin/stop-cluster.sh
/appdata/flink/bin/start-cluster.sh
```

> ⚠️ **standalone(session)模式的核心约束**:CheckpointCoordinator 运行在 JM 上,
> 它使用的 `FileSystem` 由 **集群级** `flink-conf.yaml` 创建。作业提交时的
> `--s3-access-key` / `--s3-endpoint` 等参数只写入作业 Configuration,**无法替代**
> 集群级配置,这也是"参数都传了但 JM 仍报 `No AWS Credentials provided`"的根本原因。
> 凭证必须落在所有节点的 `flink-conf.yaml` 中。

---

## 3. Flink 集群安装

### 3.1 目录结构

```
/appdata/flink/
├── conf/
│   ├── flink-conf.yaml          # 主配置
│   ├── masters                  # JM 节点列表
│   ├── workers                  # TM 节点列表
│   └── log4j2.xml              # 日志配置
├── bin/
│   ├── start-cluster.sh         # 启动集群
│   ├── stop-cluster.sh          # 停止集群
│   ├── flink                    # 作业提交 CLI
│   └── jobmanager.sh            # 单独启动 JM
├── lib/                         # 依赖 JAR
│   └── flink-dist-1.19.2.jar
├── plugins/                     # 插件(如 RocksDB)
└── log/                         # 日志输出
```

### 3.2 配置 masters 和 workers

**`/appdata/flink/conf/masters`**:

```
jm-1:8081
jm-2:8081
```

**`/appdata/flink/conf/workers`**:

```
tm-1
tm-2
tm-3
tm-4
tm-5
tm-6
```

### 3.3 分发到所有节点

```bash
# 从 JM-1 分发到所有节点
for host in jm-2 tm-1 tm-2 tm-3 tm-4 tm-5 tm-6; do
    echo "同步到 ${host}..."
    rsync -avz /appdata/flink/ flink@${host}:/appdata/flink/
done
```

---

## 4. JM HA 配置

### 4.1 ZooKeeper 部署

JM HA 依赖 ZooKeeper 进行主备选举。在 3 台节点上部署 ZK:

```bash
# 下载 ZooKeeper 3.8+
cd /opt
sudo wget https://archive.apache.org/dist/zookeeper/zookeeper-3.8.3/apache-zookeeper-3.8.3-bin.tar.gz
sudo tar -xzf apache-zookeeper-3.8.3-bin.tar.gz
sudo ln -s apache-zookeeper-3.8.3 zookeeper
sudo chown -R bdops:bdops /appdata/zookeeper

# 配置 /appdata/zookeeper/conf/zoo.cfg
cat > /appdata/zookeeper/conf/zoo.cfg << 'EOF'
tickTime=2000
initLimit=10
syncLimit=5
dataDir=/data/zookeeper
clientPort=2181
server.1=zk-1:2888:3888
server.2=zk-2:2888:3888
server.3=zk-3:2888:3888
EOF

# 创建 myid 文件(每台不同)
echo 1 > /data/zookeeper/myid   # zk-1
echo 2 > /data/zookeeper/myid   # zk-2
echo 3 > /data/zookeeper/myid   # zk-3

# 启动
/appdata/zookeeper/bin/zkServer.sh start
/appdata/zookeeper/bin/zkServer.sh status   # 查看角色(leader/follower)
```

### 4.2 Flink HA 配置

在 `flink-conf.yaml` 中配置 HA(见 §5.1 完整配置):

```yaml
# ====== JM HA ======
high-availability: org.apache.flink.runtime.highavailability.zookeeper.ZooKeeperHaServices
high-availability.zookeeper.quorum: zk-1:2181,zk-2:2181,zk-3:2181
high-availability.zookeeper.path.root: /flink
# HA metadata 存储:支持 hdfs:// 和 s3:// scheme(S3 需安装 §2.8 的 S3 插件)
# 推荐用 S3 实现跨机房容灾;华为 Pacific 的凭证/endpoint 同样写在 flink-conf.yaml,见 §2.9 与 §5.1
high-availability.storageDir: s3://flink-checkpoints/flink/ha/cluster-sz/
# high-availability.storageDir: hdfs:///flink/ha/          # HDFS 方案
# high-availability.storageDir: file:///data/flink/ha/     # 本地/NFS 方案

high-availability.cluster-id: /cluster-sz

# JM 故障后自动恢复
jobmanager.execution.failover-strategy: region
```

> **storageDir 说明**:Flink HA 的 storageDir 存储 JM 的元数据(JobGraph、CompletedCheckpoint 指针等),
> 数据量很小(每个集群 < 1MB)但 **必须持久化**,否则 JM Standby 无法从 Active 接管。
> 推荐使用 S3 存储以获得跨机房容灾能力。如果使用 S3 作为 storageDir,
> 必须确保所有节点都已按 §2.8 安装 S3 文件系统插件。

### 4.3 HA 验证

```bash
# 1. 启动集群
/appdata/flink/bin/start-cluster.sh

# 2. 查看 JM 状态(两个 JM,一个 Active 一个 Standby)
curl -s http://jm-1:8081/overview | python3 -m json.tool | grep runningJobs
curl -s http://jm-2:8081/overview | python3 -m json.tool | grep runningJobs

# 3. 模拟 JM 故障
ssh jm-1 "kill -9 \$(pidof StandaloneSessionClusterEntrypoint)"
sleep 5

# 4. 确认 Standby JM 接管
curl -s http://jm-2:8081/overview | python3 -m json.tool | grep runningJobs
# 期望: jm-2 变为 Active,作业继续运行

# 5. 恢复 jm-1(成为新 Standby)
ssh jm-1 "/appdata/flink/bin/jobmanager.sh start"
```

---

## 5. 集群配置详解

### 5.1 flink-conf.yaml

**`/appdata/flink/conf/flink-conf.yaml`**:

```yaml
# ====== 基础 ======
jobmanager.rpc.address: jm-1              # JM RPC 地址(集群模式用 masters 文件)
jobmanager.rpc.port: 6123
jobmanager.bind-host: 0.0.0.0
jobmanager.web.address: 0.0.0.0
jobmanager.web.port: 8081

# ====== JM 内存 ======
jobmanager.memory.process.size: 4096m
jobmanager.memory.flink.size: 3072m
jobmanager.memory.heap.size: 2048m
jobmanager.memory.off-heap.size: 1024m
jobmanager.memory.jvm-metaspace.size: 256m
jobmanager.memory.jvm-overhead.size: 512m

# ====== TM 内存 ======
taskmanager.memory.process.size: 32768m
taskmanager.memory.flink.size: 24576m
taskmanager.memory.framework.heap.size: 1024m
taskmanager.memory.framework.off-heap.size: 512m
taskmanager.memory.task.heap.size: 16384m
taskmanager.memory.managed.size: 6144m
taskmanager.memory.network.min: 1024m
taskmanager.memory.network.max: 2048m
taskmanager.memory.network.fraction: 0.1
taskmanager.memory.jvm-metaspace.size: 512m
taskmanager.memory.jvm-overhead.min: 384m
taskmanager.memory.jvm-overhead.max: 1024m
taskmanager.memory.jvm-overhead.fraction: 0.1

# ====== TM 配置 ======
taskmanager.numberOfTaskSlots: 4          # 每 TM 的 slot 数(= CPU 核数 / 4)
taskmanager.bind-host: 0.0.0.0

# ====== 并行度 ======
parallelism.default: 24                   # 默认并行度(= Kafka partition 数)

# ====== Checkpoint ======
execution.checkpointing.interval: 60000   # 60s
execution.checkpointing.mode: EXACTLY_ONCE
execution.checkpointing.timeout: 300000   # 5min 超时
execution.checkpointing.min-pause: 30000  # 两次 checkpoint 最小间隔 30s
execution.checkpointing.max-concurrent-checkpoints: 1
execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
execution.checkpointing.storage: filesystem
# 本地文件系统 / NFS 方案:
# state.checkpoints.dir: file:///appdata/flink/checkpoints/
# state.savepoints.dir: file:///appdata/flink/savepoints/
# HDFS 方案:
state.checkpoints.dir: hdfs:///flink/checkpoints/
state.savepoints.dir: hdfs:///flink/savepoints/
# S3 兼容对象存储方案(华为 Pacific / OBS / MinIO / AWS):
# state.checkpoints.dir: s3://flink-checkpoints/checkpoints/agg5m-sz/
# state.savepoints.dir: s3://flink-checkpoints/savepoints/

# ====== S3 文件系统插件(Checkpoint/Savepoint/HA storageDir 用 S3 时必须) ======
# Flink 1.19 官方 S3 插件:flink-s3-fs-hadoop(推荐,兼容性好,已 shaded hadoop-aws + aws-java-sdk)
# 安装方式见 §2.8;华为 Pacific 接入步骤见 §2.9,参数说明见 §5.2.5。
#
# Flink 1.19 插件对 S3 配置的处理:
#   - s3.access-key / s3.secret-key / s3.endpoint / s3.path-style-access 由 Flink 显式映射为 fs.s3a.*
#   - 其余 s3.* / s3a.* / fs.s3a.* 前缀项原样透传给 Hadoop S3A(如 s3.endpoint.region、fs.s3a.bucket.probe)
# 注意:
#   - 是 s3.path-style-access(连字符),不是 s3.path.style.access
#   - 不要配 s3.ssl.enabled / s3.region:插件不识别这两项,会被改写成
#     fs.s3a.ssl.enabled / fs.s3a.region 后忽略。SSL 由 endpoint 的 scheme 决定,
#     region 请用 s3.endpoint.region
#   - standalone(session)模式下这些项必须写在集群级 flink-conf.yaml,作业级
#     --s3-* 参数无法替代(见 §11.3.7)
#
# === 华为 OceanStor Pacific / 华为云 OBS 示例 ===
# s3.endpoint: https://10.0.8.10:8443         # Pacific 对象服务 VIP,必须带协议和端口
# s3.access-key: <AK>
# s3.secret-key: <SK>
# s3.path-style-access: true                  # Pacific/OBS 必须 true(无泛域名解析)
# s3.endpoint.region: cn-north-1              # 非空即可,用于跳过 AWS GetBucketRegion 探测
# fs.s3a.bucket.probe: 0                      # 关闭 bucket 存在性探测,少一次 HEAD 请求
#
# === AWS 原生 S3 示例 ===
# s3.access-key: AKIAXXXXXXXXXXXXXXXXX
# s3.secret-key: xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
# s3.endpoint: https://s3.ap-southeast-1.amazonaws.com
# s3.endpoint.region: ap-southeast-1
# s3.path-style-access: false
#
# === MinIO 示例 ===
# s3.access-key: minioadmin
# s3.secret-key: minioadminpassword
# s3.endpoint: http://minio.internal:9000     # MinIO 必须指定 endpoint
# s3.path-style-access: true                  # MinIO 和多数 S3 兼容服务必须 true

# ====== 状态后端 ======
state.backend: rocksdb
state.backend.rocksdb.localdir: /appdata/flink/rocksdb
state.backend.rocksdb.memory.managed: true

# ====== RocksDB 调优 ======
state.backend.rocksdb.writebuffer.size: 256mb
state.backend.rocksdb.writebuffer.count: 4
state.backend.rocksdb.writebuffer.number-to-merge: 2
state.backend.rocksdb.block.blocksize: 32kb
state.backend.rocksdb.block.cache-size: 256mb
state.backend.rocksdb.compaction.style: LEVEL

# ====== JM HA ======
high-availability: org.apache.flink.runtime.highavailability.zookeeper.ZooKeeperHaServices
high-availability.zookeeper.quorum: zk-1:2181,zk-2:2181,zk-3:2181
high-availability.zookeeper.path.root: /flink
high-availability.zookeeper.client.acl: open
# HA metadata 存储:S3 方案(推荐跨机房容灾,需安装 §2.8 S3 插件)
high-availability.storageDir: s3://flink-checkpoints/flink/ha/cluster-sz/
# high-availability.storageDir: hdfs:///flink/ha/          # HDFS 方案
# high-availability.storageDir: file:///data/flink/ha/     # 本地/NFS 方案
high-availability.cluster-id: /cluster-sz

# ====== 故障恢复 ======
jobmanager.execution.failover-strategy: region
restart-strategy: fixed-delay
restart-strategy.fixed-delay.attempts: 3
restart-strategy.fixed-delay.delay: 30s

# ====== 网络 ======
taskmanager.network.memory.fraction: 0.1
taskmanager.network.memory.max: 2048m
taskmanager.network.memory.buffers-per-channel: 8

# ====== Metrics ======
metrics.reporter.prom.class: org.apache.flink.metrics.prometheus.PrometheusReporter
metrics.reporter.prom.port: 9999
metrics.reporter.prom.interval: 15 SECONDS

# ====== Web UI ======
web.submit.enable: true
web.cancel.enable: true
rest.flamegraph.enabled: true

# ====== JDK ======
# Flink 1.19 官方支持 Java 11/17,不支持 JDK 21+。
# 系统默认 java 可能是 JDK 25(给 Kafka/StarRocks),必须显式指定 JDK 17。
env.java.home: /usr/lib/jvm/java-17-openjdk

# ====== JVM ======
# 注意:覆盖 env.java.opts.all 会丢失 Flink 默认携带的 --add-opens 参数。
# JDK 17+ 默认强封装,任何类型落到 Kryo 时,其 Chill 序列化器
# (ArraysAsListSerializer 等)反射访问 java.util 内部字段会抛
# InaccessibleObjectException(module java.base does not "opens java.util")。
# 本工程 Flink 作业已在代码层消除 Kryo(@TypeInfo 显式声明原生序列化器),
# 但仍保留 --add-opens 兜底,防止其他作业/字段意外落入 Kryo。
env.java.opts.all: >-
  --add-opens=java.base/java.lang=ALL-UNNAMED
  --add-opens=java.base/java.net=ALL-UNNAMED
  --add-opens=java.base/java.io=ALL-UNNAMED
  --add-opens=java.base/java.nio=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED
  --add-opens=java.base/java.text=ALL-UNNAMED
  --add-opens=java.base/java.time=ALL-UNNAMED
  --add-opens=java.base/java.util=ALL-UNNAMED
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED
  --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED
  --add-opens=java.base/java.util.concurrent.locks=ALL-UNNAMED
  -XX:+UseG1GC
  -XX:MaxGCPauseMillis=100
  -XX:+AlwaysPreTouch
```

### 5.2 关键参数说明

#### 5.2.1 内存配置

```
TM 总内存 (32G) = Flink 内存 (24G) + JVM Metaspace (512M) + JVM Overhead (384M-1024M)
                          |
                          ├── Framework Heap (1G)    — Flink 框架堆内存
                          ├── Framework Off-Heap (512M) — Flink 框架堆外内存
                          ├── Task Heap (16G)        — 用户算子堆内存
                          ├── Managed Memory (6G)    — RocksDB 状态
                          └── Network (1-2G)         — 网络缓冲区
```

| 参数 | 值 | 说明 |
|---|---|---|
| `task.heap.size` | 16G | 用户算子堆内存,存放窗口状态对象 |
| `managed.size` | 6G | RocksDB 使用的堆外内存 |
| `network.fraction` | 0.1 | 网络缓冲区占比(shuffle 数据传输) |
| `jvm-overhead` | 384M-1024M | GC、线程栈等 JVM 开销 |

> **调优建议**:如果 RocksDB state 过大(> 10G),增加 `managed.size` 到 12G+;如果 GC 频繁,减少 `task.heap.size`。

#### 5.2.2 Slot 配置

```
TM (16C/32G) → 4 slots → 每 slot 4C/8G
全局并行度 = TM 数 × slots/TM = 6 × 4 = 24
```

| TM 规格 | slots/TM | 全局并行度(6 TM) | 说明 |
|---|---|---|---|
| 8C/16G | 2 | 12 | 小规模 |
| 16C/32G | 4 | 24 | 推荐(生产默认) |
| 32C/64G | 8 | 48 | 大规模 |

#### 5.2.3 Checkpoint 配置

| 参数 | 值 | 说明 |
|---|---|---|
| `interval` | 60s | Checkpoint 间隔,太短会增加延迟 |
| `mode` | EXACTLY_ONCE | 精确一次语义 |
| `timeout` | 300s | 超时时间,state 大时需调大 |
| `min-pause` | 30s | 两次 checkpoint 最小间隔 |
| `max-concurrent` | 1 | 不允许并发 checkpoint |
| `externalized-retention` | RETAIN_ON_CANCELLATION | 作业取消时保留 checkpoint |

#### 5.2.4 Checkpoint 存储后端选择

`state.checkpoints.dir` 支持三种 scheme,对应不同的存储后端:

| scheme | 存储后端 | 安装前置 | 典型配置 |
|---|---|---|---|
| `file://` | 本地文件系统 / NFS / NAS | 无 | `file:///data/flink-checkpoints/` |
| `hdfs://` | HDFS | Hadoop 集群 | `hdfs:///flink/checkpoints/` |
| `s3://` | S3 / MinIO / S3 兼容存储 | flink-s3-fs-hadoop 插件(见 §2.8) | `s3://bucket-name/flink/checkpoints/` |

**S3 存储后端的两种配置方式**:

**方式 A:flink-conf.yaml(集群级,standalone 模式唯一有效方式)**

```yaml
# /appdata/flink/conf/flink-conf.yaml
state.checkpoints.dir: s3://flink-checkpoints/checkpoints/agg5m-bj/
state.savepoints.dir: s3://flink-checkpoints/savepoints/
s3.endpoint: https://10.0.8.10:8443
s3.access-key: <AK>
s3.secret-key: <SK>
s3.path-style-access: true
s3.endpoint.region: cn-north-1
```

**方式 B:作业 CLI 参数注入(作业级,仅适用于 local 模式调试)**

```bash
flink run ... \
  --checkpoint-path s3://flink-checkpoints/checkpoints/agg5m-bj \
  --s3-endpoint https://10.0.8.10:8443 \
  --s3-access-key <AK> \
  --s3-secret-key <SK> \
  --s3-path-style true
```

> ⚠️ **standalone(session)模式必须用方式 A**。CheckpointCoordinator 在 JM 上,
> JM 的 `FileSystem` 由集群级 `flink-conf.yaml` 创建,作业级 `--s3-*` 参数不会进入
> JM 的 FileSystem 初始化流程,表现为 checkpoint 一触发就失败并报
> `NoAuthWithAWSException: No AWS Credentials provided`。方式 B 仅用于 local 模式调试。
>
> 作业启动时 `Agg5mJob` 会检测 `--checkpoint-path` 是否以 `s3://` 开头并注入上述参数;
> 如果缺少 S3 插件,会在首次 checkpoint 时报 `UnsupportedFileSystemSchemeException`,
> 需按 §2.8 安装 flink-s3-fs-hadoop 插件。

#### 5.2.5 华为 OceanStor Pacific 配置要点

接入步骤(创建桶、授权、证书、分发)见 §2.9,本节只说明参数含义与调优:

| 配置项 | 推荐值 | 说明 |
|---|---|---|
| `s3.endpoint` | `https://<VIP>:<端口>` | 必须带协议和端口;Pacific 不提供 DNS 泛解析 |
| `s3.access-key` / `s3.secret-key` | 对象用户的 AK/SK | 三项(endpoint + AK + SK)必须同时出现在 flink-conf.yaml |
| `s3.path-style-access` | `true` | 必须;否则请求发往 `<bucket>.<endpoint>` 导致 `UnknownHostException` |
| `s3.endpoint.region` | 任意非空值,如 `cn-north-1` | 跳过 `GetBucketRegion` 探测,避免初始化阶段失败 |
| `fs.s3a.bucket.probe` | `0` | 关闭 bucket 存在性探测,减少一次 HEAD 请求 |
| `fs.s3a.connection.timeout` | `60000` | 跨机房或存储侧较慢时调大 |
| `fs.s3a.connection.request.timeout` | `300000` | 大 state 上传/下载时调大 |
| `fs.s3a.attempts.maximum` | `5` | 网络抖动重试次数 |
| `fs.s3a.multipart.size` | `64MB`(默认) | 分片大小;Pacific 单对象上限 10000 分片,64MB × 10000 ≈ 640GB,单次 checkpoint 不会触及 |
| `fs.s3a.signing-algorithm` | 不配置(SigV4) | 仅当 Pacific 版本只支持 V2 签名时设为 `S3SignerType` |

**最小权限集**(桶策略):

```
s3:ListBucket          s3:GetBucketLocation
s3:PutObject           s3:GetObject
s3:DeleteObject        s3:AbortMultipartUpload
```

**验证 checkpoint 真正落盘**:

```bash
# 作业跑满一个 checkpoint 周期(默认 60s)后执行
aws --endpoint-url https://10.0.8.10:8443 s3 ls s3://flink-checkpoints/checkpoints/agg5m-sz/
# 期望:看到 chk-<n> 目录,且 Flink Web UI 的 Checkpoints 页显示 Completed
```

---

## 6. 作业部署

### 6.1 打包

```bash
cd examples/flink-agg5m-starrocks

# 编译打包
mvn clean package -Pprod

# 产物
ls -la target/flink-agg5m-starrocks-1.0.0.jar
# 期望: ~35MB fat jar
```

### 6.2 上传 JAR

```bash
# 上传到 JM 节点
scp target/flink-agg5m-starrocks-1.0.0.jar jm-1:/appdata/flink/jobs/

# 如果用 Web UI 提交,也可通过浏览器上传
```

### 6.3 提交作业

#### 6.3.1 标准提交命令(北京示例)

```bash
/appdata/flink/bin/flink run \
  -d \
  -p 24 \
  -c com.lynnyq.promgw.Agg5mJob \
  /appdata/flink/jobs/flink-agg5m-starrocks-1.0.0.jar \
  --env prod \
  --kafka-brokers kafka-1.bj:9094,kafka-2.bj:9094,kafka-3.bj:9094 \
  --topic prom.bj.routed.app_business \
  --group-id flink-agg5m-bj-app-business \
  --kafka-start-from committed \
  --kafka-offset-reset latest \
  --starrocks-host <beijing-fe-vip> \
  --starrocks-port 8030 \
  --starrocks-db observability \
  --starrocks-table metrics_5m \
  --starrocks-user root \
  --starrocks-password "" \
  --label-prefix bj_5m \
  --dlq-topic prom.bj.dlq.sr.5m \
  --dlq-enabled true \
  --sr-batch-size 500 \
  --sr-batch-interval-ms 10000 \
  --source-parallelism 24 \
  --agg-parallelism 24 \
  --window-minutes 5 \
  --checkpoint-path hdfs:///flink/checkpoints/agg5m-bj \
  --checkpoint-interval-ms 60000 \
  --allowed-lateness-ms 30000 \
  --watermark-idleness-ms 60000
```

**命令参数说明**:

| 参数块 | 参数 | 值 | 说明 |
|---|---|---|---|
| **Flink CLI** | `-d` | - | detached 模式,提交后立即返回 |
| | `-p` | `24` | 全局并行度,必须 = topic partition 数(64 分区场景可提至 64) |
| | `-c` | `com.lynnyq.promgw.Agg5mJob` | Main Class,包名已从 `com.example.promgw` 改为 `com.lynnyq.promgw` |
| **基础** | `--env` | `prod` | 开启 SASL_SSL + SCRAM-SHA-512 + gzip + hdfs checkpoint 预设 |
| **Kafka** | `--kafka-brokers` | `kafka-1.bj:9094,...` | 本城 Kafka broker 列表,9094 是 SASL_SSL 端口 |
| | `--topic` | `prom.bj.routed.app_business` | 消费的 routed topic,四路由 topic 之一 |
| | `--group-id` | `flink-agg5m-bj-app-business` | consumer group,每城每业务唯一 |
| **Offset** | `--kafka-start-from` | `committed` | 从已提交位点继续消费。首次部署可用 `latest`/`earliest`/`timestamp`,见 §6.3.2 |
| | `--kafka-offset-reset` | `latest` | 无已提交位点时的回退策略 |
| **StarRocks** | `--starrocks-host` | `<beijing-fe-vip>` | FE VIP,Stream Load 直连 FE,FE 自动 307 到 BE |
| | `--starrocks-port` | `8030` | FE HTTP 端口,StarRocks 无独立 Stream Load 端口 |
| | `--label-prefix` | `bj_5m` | Stream Load Label 前缀,每城必须唯一防冲突 |
| **DLQ** | `--dlq-topic` | `prom.bj.dlq.sr.5m` | StarRocks 写入失败时的死信 topic |
| | `--dlq-enabled` | `true` | 关闭后写入失败直接抛异常,作业会重启 |
| **攒批** | `--sr-batch-size` | `500` | 攒批行数,达到即 flush HTTP 请求 |
| | `--sr-batch-interval-ms` | `10000` | 攒批时间上限,超时强制 flush |
| **并行度** | `--source-parallelism` | `24` | Kafka Source 并行度,**必须 = topic partition 数** |
| | `--agg-parallelism` | `24` | 窗口聚合并行度,建议 = source 并行度避免 shuffle |
| **窗口** | `--window-minutes` | `5` | tumbling event-time 窗口大小,不要改 |
| | `--allowed-lateness-ms` | `30000` | 允许的事件时间乱序 |
| | `--watermark-idleness-ms` | `60000` | subtask 空闲超时后标记 idle,防止卡死全局 watermark |
| **容错** | `--checkpoint-path` | `hdfs:///flink/checkpoints/agg5m-bj` | Checkpoint 存储路径,支持 `hdfs://` / `s3://` / `file://`,S3 配置见 §11.3.7 |
| | `--checkpoint-interval-ms` | `60000` | Checkpoint 间隔,默认 60s |

#### 6.3.2 按 sysid 分表提交(S 系统多租户)

当 prom-gw 按 sysid 将数据路由到不同 Kafka topic,且需要按 sysid 写入不同 StarRocks 表时,使用多 topic 消费 + sysid-table-mapping:

```bash
/appdata/flink/bin/flink run \
  -d \
  -p 24 \
  -c com.lynnyq.promgw.Agg5mJob \
  /appdata/flink/jobs/flink-agg5m-starrocks-1.0.0.jar \
  --env prod \
  --kafka-brokers kafka-1.bj:9094,kafka-2.bj:9094,kafka-3.bj:9094 \
  --topics prom.bj.routed.s001,prom.bj.routed.s002,prom.bj.routed.default \
  --group-id flink-agg5m-bj-systems \
  --kafka-start-from committed \
  --kafka-offset-reset latest \
  --starrocks-host <beijing-fe-vip> \
  --starrocks-port 8030 \
  --starrocks-db observability \
  --sysid-table-mapping "s001=metrics_s001_5m,s002=metrics_s002_5m" \
  --default-table metrics_default_5m \
  --starrocks-user root \
  --starrocks-password "" \
  --label-prefix bj_5m \
  --dlq-topic prom.bj.dlq.sr.5m \
  --dlq-enabled true \
  --sr-batch-size 500 \
  --sr-batch-interval-ms 10000 \
  --source-parallelism 24 \
  --agg-parallelism 24 \
  --window-minutes 5 \
  --checkpoint-path hdfs:///flink/checkpoints/agg5m-bj-systems \
  --checkpoint-interval-ms 60000 \
  --allowed-lateness-ms 30000 \
  --watermark-idleness-ms 60000
```

**sysid 路由参数说明**:

| 参数 | 值 | 说明 |
|---|---|---|
| `--topics` | `prom.bj.routed.s001,prom.bj.routed.s002,prom.bj.routed.default` | 多 topic 消费(逗号分隔),替代单 topic `--topic` |
| `--sysid-table-mapping` | `s001=metrics_s001_5m,s002=metrics_s002_5m` | sysid → StarRocks 表名映射,逗号分隔多个 `sysid=table` 对 |
| `--default-table` | `metrics_default_5m` | 兜底表,未在 mapping 中的 sysid 写入此表(不填则丢弃并计数) |

**路由逻辑**:
- `sysidTableMap` 非空 → 多表模式,每表独立 buffer + 独立 Stream Load client
- `sysidTableMap` 为空 → 单表模式(向后兼容,写入 `--starrocks-table`)
- 未知 sysid + 无 `--default-table` → 丢弃,指标 `srUnknownSysidDropRows` 计数

**DLQ 配置说明(sysid 分表模式)**:
- DLQ topic 仍使用统一的 `prom.<city>.dlq.sr.5m`,**不按 sysid 拆分**
- 每条 DLQ 消息携带 `table` 字段(目标 StarRocks 表名,如 `metrics_s001_5m`)
- DLQ 重放工具按 `table` 字段分桶,分别写入对应表,无需为每个 sysid 单独部署重放进程
- 详见 [DLQ 重放工具部署文档](14-dlq-replayer-deployment.md) §3.4 sysid 分表模式配置

**新增 S 系统配置步骤**(无需改代码):
1. prom-gw `rules.yaml` 追加 `sysid` 匹配规则 → 新 topic
2. Kafka 预创建 `prom.<city>.routed.<sysid>` topic
3. StarRocks 建表 `metrics_<sysid>_5m`(Flink 实时写入)+ `metrics_<sysid>_1h` + `metrics_<sysid>_1d`(级联聚合),并创建 `agg_5m_to_1h_<sysid>`、`agg_1h_to_1d_<sysid>` 两个周期任务
4. Flink 重启,`--topics` 追加新 topic,`--sysid-table-mapping` 追加 `sysid=table`

#### 6.3.3 Kafka Offset 起始策略详解

Flink Kafka Source 支持 4 种起始位点策略,通过 `--kafka-start-from` 指定:

| 策略 | 说明 | 典型场景 |
|---|---|---|
| `committed`(默认) | 从 consumer group 已提交位点继续消费 | **日常运行/故障恢复**,精确衔接上次消费位置 |
| `earliest` | 从 topic 最早可用消息开始消费 | **补数据/重跑全量**,如 Kafka 数据保留 7 天,从 7 天前开始 |
| `latest` | 从 topic 最新位置开始消费(跳过历史) | **首次部署不回溯历史**,只消费新写入的数据 |
| `timestamp` | 从指定时间戳之后的第一条消息开始消费 | **定点补数据**,如从 "2026-09-01 08:00:00" 之后开始回放 |

**`committed` 策略的补充参数**:当 consumer group 没有任何已提交位点(首次启动或位点过期)时,`--kafka-offset-reset` 决定回退行为:

| 值 | 说明 | 生产建议 |
|---|---|---|
| `latest`(默认) | 无位点时从最新位置开始,跳过历史数据 | 新 group 首次启动,不回溯历史 |
| `earliest` | 无位点时从最早位置开始,消费全量历史 | 新 group 需要补数据 |
| `none` | 无位点时直接抛异常,作业启动失败 | 强校验场景,确保不丢数据也不重复 |

**`timestamp` 策略的补充参数**:

```bash
# 从 2026-09-01 00:00:00(北京时间)之后的第一条消息开始消费
--kafka-start-from timestamp \
--kafka-start-timestamp 1756656000000
```

> **⚠️ 重要**:`kafka-start-from` 只在 **首次部署** 或 **显式覆盖位点** 时生效。如果通过 Savepoint 恢复(`flink run -s ...`),Flink 会忽略此参数,直接从 Savepoint 中保存的位点继续消费。

**常见场景的 Offset 配置**:

| 场景 | `kafka-start-from` | `kafka-offset-reset` | 说明 |
|---|---|---|---|
| 首次部署,不回溯历史 | `committed` | `latest` | 生产默认配置 |
| 首次部署,需要补历史数据 | `committed` | `earliest` | 消费 topic 中全部存量消息 |
| 从指定时间点补数据 | `timestamp` | - | 配合 `kafka-start-timestamp` |
| 故障恢复(Savepoint) | 任意 | 任意 | **被忽略**,Savepoint 位点优先 |
| 临时跳过堆积消息 | `latest` | - | 丢弃历史,只消费实时 |

### 6.4 参数模板(各城)

| 参数 | 深圳 | 合肥 | 北京 |
|---|---|---|---|
| `--kafka-brokers` | `kafka-1.sz:9094,...` | `kafka-1.hf:9094,...` | `kafka-1.bj:9094,...` |
| `--topic` | `prom.sz.routed.app_business` | `prom.hf.routed.app_business` | `prom.bj.routed.app_business` |
| `--group-id` | `flink-agg5m-sz-app-business` | `flink-agg5m-hf-app-business` | `flink-agg5m-bj-app-business` |
| `--kafka-start-from` | `committed` | `committed` | `committed` |
| `--kafka-offset-reset` | `latest` | `latest` | `latest` |
| `--starrocks-host` | `<beijing-fe-vip>` | `<beijing-fe-vip>` | `<beijing-fe-vip>` |
| `--label-prefix` | `sz_5m` | `hf_5m` | `bj_5m` |
| `--dlq-topic` | `prom.sz.dlq.sr.5m` | `prom.hf.dlq.sr.5m` | `prom.bj.dlq.sr.5m` |
| `-p` (并行度) | 24 | 8 | 24 |

> **S 系统多租户场景**:上表为单 topic(app_business)场景的参数模板。按 sysid 分表时,使用 `--topics`(多 topic)、`--sysid-table-mapping`、`--default-table` 替代 `--topic` 和 `--starrocks-table`,详见 §6.3.2。

### 6.5 通过 Web UI 提交

1. 访问 `http://jm-1:8081`
2. 左侧菜单 → "Submit new Job"
3. 上传 JAR 文件
4. 填入 Main Class: `com.lynnyq.promgw.Agg5mJob`
5. 填入 Program Arguments(同 §6.3 的参数)
6. 设置 Parallelism: 24
7. 点击 "Submit"

### 6.6 作业管理

```bash
# 查看运行中的作业
/appdata/flink/bin/flink list -r

# 查看所有作业(含已完成)
/appdata/flink/bin/flink list -a

# 取消作业(正常停止,触发 Savepoint)
/appdata/flink/bin/flink stop --savepointPath hdfs:///flink/savepoints/ <job-id>

# 取消作业(立即停止,不触发 Savepoint)
/appdata/flink/bin/flink cancel <job-id>

# 从 Savepoint 恢复
/appdata/flink/bin/flink run -s hdfs:///flink/savepoints/savepoint-xxxxx -d -p 24 \
  -c com.lynnyq.promgw.Agg5mJob \
  /appdata/flink/jobs/flink-agg5m-starrocks-1.0.0.jar \
  --env prod ...
```

---

## 7. Checkpoint 与 Savepoint

### 7.1 Checkpoint 管理

Checkpoint 是 Flink 自动触发的增量状态快照,用于故障恢复:

```bash
# 查看作业的 Checkpoint 统计
curl -s http://jm-1:8081/jobs/<job-id>/checkpoints | python3 -m json.tool

# 查看 Checkpoint 详情
curl -s http://jm-1:8081/jobs/<job-id>/checkpoints/details/<checkpoint-id> | python3 -m json.tool

# 列出 HDFS 上的 Checkpoint
hdfs dfs -ls /flink/checkpoints/agg5m-sz/

# 清理旧 Checkpoint(Flink 会自动清理,通常无需手动)
hdfs dfs -rm -r /flink/checkpoints/agg5m-sz/ckpt-000023

# 列出 S3/MinIO 上的 Checkpoint(使用 aws cli 或 mc)
aws s3 ls s3://my-bucket/flink/checkpoints/agg5m-sz/
# 华为 Pacific 需显式指定 endpoint
aws --endpoint-url https://10.0.8.10:8443 s3 ls s3://flink-checkpoints/checkpoints/agg5m-sz/
# 或用 MinIO mc 工具
mc ls myminio/flink-checkpoints/agg5m-sz/

# 清理 S3 Checkpoint
aws s3 rm s3://my-bucket/flink/checkpoints/agg5m-sz/ckpt-000023 --recursive
```

### 7.2 Savepoint 管理

Savepoint 是手动触发的全量状态快照,用于升级、迁移:

```bash
# 触发 Savepoint(作业继续运行)
/appdata/flink/bin/flink savepoint <job-id> hdfs:///flink/savepoints/

# 停止作业并触发 Savepoint
/appdata/flink/bin/flink stop --savepointPath hdfs:///flink/savepoints/ <job-id>

# 从 Savepoint 恢复
/appdata/flink/bin/flink run -s hdfs:///flink/savepoints/savepoint-xxxxx \
  -d -p 24 -c com.lynnyq.promgw.Agg5mJob \
  /appdata/flink/jobs/flink-agg5m-starrocks-1.0.0.jar --env prod ...

# 删除 Savepoint
/appdata/flink/bin/flink savepoint -d hdfs:///flink/savepoints/savepoint-xxxxx
```

### 7.3 Checkpoint vs Savepoint

| 维度 | Checkpoint | Savepoint |
|---|---|---|
| 触发方式 | 自动(定时) | 手动 |
| 格式 | 增量(RocksDB) | 全量 |
| 用途 | 故障恢复 | 升级、迁移、A/B 测试 |
| 保留 | 作业取消时可选保留 | 手动删除前永久保留 |
| 性能影响 | 小(增量) | 较大(全量) |
| 格式兼容 | 版本相关 | 跨版本兼容(向后兼容) |

### 7.4 滚动升级流程

```bash
# 1. 触发 Savepoint
SAVEPOINT_PATH=$(/appdata/flink/bin/flink stop \
  --savepointPath hdfs:///flink/savepoints/ \
  <job-id> | grep "Savepoint completed" | grep -oP 'at \K[^ ]+')
echo "Savepoint: ${SAVEPOINT_PATH}"

# 2. 替换 JAR
scp target/flink-agg5m-starrocks-1.1.0.jar jm-1:/appdata/flink/jobs/

# 3. 从 Savepoint 恢复
/appdata/flink/bin/flink run -s ${SAVEPOINT_PATH} \
  -d -p 24 -c com.lynnyq.promgw.Agg5mJob \
  /appdata/flink/jobs/flink-agg5m-starrocks-1.1.0.jar \
  --env prod ...

# 4. 验证作业正常运行
curl -s http://jm-1:8081/jobs/overview | python3 -m json.tool

# 5. 清理旧 Savepoint(可选)
/appdata/flink/bin/flink savepoint -d ${SAVEPOINT_PATH}
```

---

## 8. 监控部署

### 8.1 Prometheus 指标暴露

Flink 1.19 内置 Prometheus Reporter,在 `flink-conf.yaml` 中已配置:

```yaml
metrics.reporter.prom.class: org.apache.flink.metrics.prometheus.PrometheusReporter
metrics.reporter.prom.port: 9999
metrics.reporter.prom.interval: 15 SECONDS
```

```bash
# 验证
curl -s http://tm-1:9999/metrics | head -20
```

### 8.2 Prometheus 抓取配置

```yaml
# prometheus.yml
scrape_configs:
  - job_name: flink-jm
    static_configs:
      - targets:
        - jm-1:9999
        - jm-2:9999
    scrape_interval: 15s

  - job_name: flink-tm
    static_configs:
      - targets:
        - tm-1:9999
        - tm-2:9999
        - tm-3:9999
        - tm-4:9999
        - tm-5:9999
        - tm-6:9999
    scrape_interval: 15s
```

### 8.3 关键监控指标

| 指标 | Flink metric | 告警阈值 |
|---|---|---|
| 消费速率 | `flink_taskmanager_job_task_numRecordsInPerSecond` | 突降 50% |
| 输出速率 | `flink_taskmanager_job_task_numRecordsOutPerSecond` | 突降 50% |
| 事件时间延迟 | `flink_taskmanager_job_task_currentEventTimeLag` | > 60s |
| 处理延迟 | `flink_taskmanager_job_task_backPressuredTimeMsPerSecond` | > 1000ms/s |
| Checkpoint 耗时 | `flink_taskmanager_job_lastCheckpointDuration` | > 60s |
| Checkpoint 失败 | `flink_taskmanager_job_numFailedCheckpoints` | > 0 |
| Checkpoint 大小 | `flink_taskmanager_job_lastCheckpointSize` | - |
| Kafka Consumer Lag | `flink_taskmanager_job_task_KafkaSource_records_lag_max` | > 10000 |
| TM 内存使用 | `flink_taskmanager_Status_JVM_Memory_Direct_MemoryUsed` | > 80% |
| GC 暂停 | `flink_taskmanager_Status_JVM_GarbageCollector_TotalTime` | > 500ms |
| SR 批量 flush 成功 | `flink_taskmanager_job_task_promgw_srFlushSuccess` | - |
| SR 批量 flush 失败 | `flink_taskmanager_job_task_promgw_srFlushFailure` | > 0 |
| SR DLQ 行数 | `flink_taskmanager_job_task_promgw_srDlqRows` | > 0 告警 |
| SR 未知 sysid 丢弃行数 | `flink_taskmanager_job_task_promgw_srUnknownSysidDropRows` | > 0 告警(多表模式下 sysid 未配置 mapping) |
| Decode 失败 | `flink_taskmanager_job_task_promgw_decodeFailures` | > 0 告警 |

### 8.4 告警规则

**`/etc/prometheus/rules/flink-alerts.yaml`**:

```yaml
groups:
  - name: flink
    rules:
      # 作业失败
      - alert: FlinkJobFailed
        expr: flink_jobmanager_numRunningJobs < 1
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Flink 作业已停止"

      # 消费滞后
      - alert: FlinkConsumerLagHigh
        expr: flink_taskmanager_job_task_KafkaSource_records_lag_max > 10000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Flink Kafka 消费 lag > 10000"

      # 事件时间延迟
      - alert: FlinkEventTimeLagHigh
        expr: flink_taskmanager_job_task_currentEventTimeLag > 60000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Flink 事件时间延迟 > 60s"

      # Checkpoint 失败
      - alert: FlinkCheckpointFailed
        expr: increase(flink_taskmanager_job_numFailedCheckpoints[5m]) > 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Flink Checkpoint 失败"

      # Checkpoint 耗时过长
      - alert: FlinkCheckpointSlow
        expr: flink_taskmanager_job_lastCheckpointDuration > 60000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Flink Checkpoint 耗时 > 60s"

      # TM 宕机
      - alert: FlinkTaskManagerDown
        expr: count(up{job="flink-tm"} == 0) > 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Flink TaskManager 宕机"

      # StarRocks Stream Load flush 失败
      - alert: StarRocksFlushFailure
        expr: increase(flink_taskmanager_job_task_promgw_srFlushFailure[5m]) > 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "StarRocks Stream Load 批量写入失败,数据已进入 DLQ"

      # DLQ 行数增长(StarRocks 持续不可用)
      - alert: StarRocksDlqRowsIncreasing
        expr: increase(flink_taskmanager_job_task_promgw_srDlqRows[10m]) > 0
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "StarRocks DLQ 行数持续增长,检查 StarRocks 可用性"

      # Decode 失败(Kafka 消息格式异常)
      - alert: FlinkDecodeFailures
        expr: increase(flink_taskmanager_job_task_promgw_decodeFailures[5m]) > 0
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Flink Kafka 消息解码失败,检查 prom-gw 编码格式"
```

### 8.5 Grafana Dashboard

| Dashboard | ID | 说明 |
|---|---|---|
| Flink Dashboard | 11000 | 作业概览、消费速率、Checkpoint |
| Flink RocksDB | 14932 | RocksDB state 监控 |

---

## 9. 性能调优

### 9.1 并行度调优

| 阶段 | 并行度 | 说明 |
|---|---|---|
| Kafka Source | = partition 数 | 1:1 消费,确保吞吐 |
| Dedup + Decode | = source 并行度 | 同链路 |
| 窗口聚合 | = source 并行度 | 避免 shuffle |
| StarRocks Sink | = source 并行度 / 2 | 攒批 Stream Load(BufferingStarRocksSink),每 subtask 独立攒批 |

```bash
# 命令行指定各阶段并行度(在 Agg5mJob 代码中已支持)
--source-parallelism 24
--agg-parallelism 24
```

### 9.2 RocksDB 调优

```yaml
# flink-conf.yaml
state.backend.rocksdb.memory.managed: true        # 使用 managed memory
state.backend.rocksdb.writebuffer.size: 256mb      # 写缓冲,减少 flush 频率
state.backend.rocksdb.writebuffer.count: 4         # 最大写缓冲数
state.backend.rocksdb.writebuffer.number-to-merge: 2  # 合并时的写缓冲数
state.backend.rocksdb.block.blocksize: 32kb        # 块大小
state.backend.rocksdb.block.cache-size: 256mb      # 块缓存
state.backend.rocksdb.compaction.style: LEVEL      # 层级压缩
```

### 9.3 网络缓冲区调优

```yaml
# 适用于高吞吐场景
taskmanager.network.memory.fraction: 0.15          # 网络内存占比
taskmanager.network.memory.max: 4096m              # 最大网络内存
taskmanager.network.memory.buffers-per-channel: 4  # 每 channel 缓冲区数
```

### 9.4 作业级调优(Agg5mJob)

| 参数 | 默认值 | 调优建议 | 说明 |
|---|---|---|---|
| `--window-minutes` | 5 | 不要改 | 5min 是设计要求 |
| `--allowed-lateness-ms` | 30000 | 10000-60000 | 允许的事件时间乱序,影响窗口触发延迟 |
| `--watermark-idleness-ms` | 60000 | 30000-120000 | 空闲 subtask 标记超时,防止卡死全局 watermark |
| `--checkpoint-interval-ms` | 60000 | 30000-120000 | 太短影响吞吐,太长影响恢复 |
| `--source-parallelism` | 4 | = partition 数 | 确保 1:1 消费 |
| `--agg-parallelism` | 4 | = source 并行度 | 避免 shuffle |
| `--sr-batch-size` | 500 | 200-2000 | 攒批行数上限,达到即 flush。越大 HTTP 请求数越少,但内存占用越高 |
| `--sr-batch-interval-ms` | 10000 | 5000-30000 | 攒批时间上限(ms),超时即 flush。确保 5min 窗口数据在下次窗口触发前写入 |
| `--kafka-start-from` | `committed` | 见 §6.3.2 | 起始位点策略,生产默认 `committed` |
| `--kafka-offset-reset` | `latest` | `latest` / `earliest` | 新 group 无位点时的回退策略 |

### 9.5 JVM 调优

```yaml
# flink-conf.yaml(必须保留 --add-opens,理由见 5.1 JVM 说明)
env.java.opts.all: >-
  --add-opens=java.base/java.util=ALL-UNNAMED
  --add-opens=java.base/java.lang=ALL-UNNAMED
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED
  -XX:+UseG1GC
  -XX:MaxGCPauseMillis=100
  -XX:+AlwaysPreTouch
  -XX:+ExplicitGCInvokesConcurrent
```

---

## 10. 运维操作

### 10.1 集群启停

```bash
# 启动整个集群(JM + TM)
/appdata/flink/bin/start-cluster.sh

# 停止整个集群
/appdata/flink/bin/stop-cluster.sh

# 单独启动 / 停止 JM
/appdata/flink/bin/jobmanager.sh start
/appdata/flink/bin/jobmanager.sh stop

# 单独启动 / 停止 TM
/appdata/flink/bin/taskmanager.sh start
/appdata/flink/bin/taskmanager.sh stop
```

### 10.2 滚动重启 TM

```bash
# 逐台重启 TM(不影响作业运行,前提:有足够 slot)
for tm in tm-1 tm-2 tm-3 tm-4 tm-5 tm-6; do
    echo "重启 ${tm}..."
    ssh ${tm} "/appdata/flink/bin/taskmanager.sh stop"
    sleep 5
    ssh ${tm} "/appdata/flink/bin/taskmanager.sh start"
    sleep 10
    # 等待 TM 注册到 JM
    curl -s http://jm-1:8081/taskmanagers | python3 -m json.tool | grep ${tm}
done
```

### 10.3 日志查看

```bash
# JM 日志
tail -f /applog/flink/flink-*-standalonesession-*.log

# TM 日志
tail -f /applog/flink/flink-*-taskexecutor-*.log

# 作业日志(在 TM 上)
ls /applog/flink/
# flink-flink-agg5m-sz-*_*.log

# 查看错误日志
grep -i "error\|exception\|failed" /applog/flink/flink-*.log | tail -50
```

### 10.4 作业状态排查

```bash
# 查看作业概览
curl -s http://jm-1:8081/jobs/overview | python3 -m json.tool

# 查看作业详情(含各算子指标)
curl -s http://jm-1:8081/jobs/<job-id> | python3 -m json.tool

# 查看作业异常
curl -s http://jm-1:8081/jobs/<job-id>/exceptions | python3 -m json.tool

# 查看 Backpressure
curl -s http://jm-1:8081/jobs/<job-id>/vertices/<vertex-id>/backpressure | python3 -m json.tool

# 查看 Watermark
curl -s http://jm-1:8081/jobs/<job-id>/vertices/<vertex-id>/watermarks | python3 -m json.tool
```

### 10.5 常见问题处理

| 现象 | 排查 | 解决 |
|---|---|---|
| 作业启动即失败 | 查看作业异常日志 | 检查 Kafka 连接、StarRocks 可达性、参数格式 |
| 消费 lag 持续增大 | 查看 TM 指标,检查 Backpressure | 扩 partition / 扩 TM / 调整并行度 |
| Checkpoint 超时 | 查看 state 大小,RocksDB IOPS | 增大 managed memory / 用 SSD / 增大 checkpoint timeout |
| Checkpoint 失败 | 查看异常日志 | 检查 HDFS 连通性 / 磁盘空间 |
| StarRocks 写入失败 | 查看 Sink 异常日志,检查 `srFlushFailure` / `srDlqRows` 指标 | 检查 FE VIP 可达性 / Label 冲突 / BE 压力 / DLQ Kafka 可达性 |
| 攒批延迟过高 | 查看 `srFlushSuccess` 速率与 buffer 大小 | 调小 `--sr-batch-size` 或 `--sr-batch-interval-ms` |
| JM 内存不足 | 查看 JM 日志,GC 情况 | 增大 JM 内存 / 减少作业数 |
| TM OOM | 查看 TM 日志 | 增大 task.heap / 减少 slot 数 / 优化 state |

### 10.6 资源调优速查表

| 场景 | TM 规格 | slots/TM | TM 数 | 并行度 | managed | 说明 |
|---|---|---|---|---|---|---|
| 本地开发 | 4C/8G | 2 | 1 | 4 | 1G | 单节点 |
| 小型生产 | 8C/16G | 2 | 2 | 4 | 2G | < 100K samples/s |
| 中型生产 | 16C/32G | 4 | 4 | 16 | 6G | 100K-1M samples/s |
| 大型生产 | 16C/32G | 4 | 6 | 24 | 8G | > 1M samples/s(推荐) |
| 超大规模 | 32C/64G | 8 | 8 | 64 | 16G | > 5M samples/s |

---

## 11. 附录

### 11.1 配置文件清单

| 文件 | 位置 | 用途 |
|---|---|---|
| `flink-conf.yaml` | `/appdata/flink/conf/flink-conf.yaml` | 主配置 |
| `masters` | `/appdata/flink/conf/masters` | JM 节点列表 |
| `workers` | `/appdata/flink/conf/workers` | TM 节点列表 |
| `log4j2.xml` | `/appdata/flink/conf/log4j2.xml` | 日志配置 |
| `flink-agg5m-starrocks-1.0.0.jar` | `/appdata/flink/jobs/` | 作业 JAR |
| `zoo.cfg` | `/appdata/zookeeper/conf/zoo.cfg` | ZooKeeper 配置 |

### 11.2 常用命令速查

```bash
# 集群管理
/appdata/flink/bin/start-cluster.sh
/appdata/flink/bin/stop-cluster.sh
/appdata/flink/bin/jobmanager.sh start|stop
/appdata/flink/bin/taskmanager.sh start|stop

# 作业管理
/appdata/flink/bin/flink list -r|-a
/appdata/flink/bin/flink run -d -p 24 -c <main-class> <jar> [args]
/appdata/flink/bin/flink cancel <job-id>
/appdata/flink/bin/flink stop --savepointPath <path> <job-id>

# Savepoint
/appdata/flink/bin/flink savepoint <job-id> <path>
/appdata/flink/bin/flink run -s <savepoint-path> ...
/appdata/flink/bin/flink savepoint -d <savepoint-path>

# 查看状态
curl -s http://jm-1:8081/jobs/overview | python3 -m json.tool
curl -s http://jm-1:8081/taskmanagers | python3 -m json.tool
curl -s http://jm-1:8081/jobs/<job-id>/checkpoints | python3 -m json.tool
```

### 11.3 命令行参数完整列表

#### 11.3.1 基础配置

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--env` | `local` | 环境预设:`local` / `prod`。`prod` 自动开启 SASL_SSL + SCRAM-SHA-512 + gzip + hdfs checkpoint |

#### 11.3.2 Kafka 消费

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--kafka-brokers` | `localhost:9092` | Kafka broker 地址列表,逗号分隔 |
| `--topic` | `prom.local.routed.app_business` | 消费的 Kafka topic(单 topic 模式) |
| `--topics` | (空) | 多 topic 消费,逗号分隔(如 `prom.bj.routed.s001,prom.bj.routed.s002`)。设置后替代 `--topic` |
| `--group-id` | `flink-agg5m-local` | Kafka consumer group ID,每城唯一 |
| `--source-parallelism` | `4` | Kafka Source 并行度,**必须 = topic partition 数** |

#### 11.3.3 Kafka Offset 策略

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--kafka-start-from` | `committed` | 起始位点策略:`committed` / `earliest` / `latest` / `timestamp`(见 §6.3.3) |
| `--kafka-offset-reset` | `latest` | `committed` 策略下无已提交位点时的重置策略:`earliest` / `latest` / `none` |
| `--kafka-start-timestamp` | `0` | `start-from=timestamp` 时必填,epoch millis(如 `1756656000000`) |

#### 11.3.4 StarRocks 写入

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--starrocks-host` | `localhost` | StarRocks FE VIP(Stream Load 直连 FE,FE 自动 307 redirect 到 BE) |
| `--starrocks-port` | `8030` | StarRocks FE HTTP 端口(Stream Load 复用,无独立 8070) |
| `--starrocks-db` | `observability` | StarRocks 数据库名 |
| `--starrocks-table` | `metrics_5m` | StarRocks 目标表(单表模式,`sysid-table-mapping` 为空时使用) |
| `--sysid-table-mapping` | (空) | sysid → 表名映射,逗号分隔 `sysid=table` 对(如 `s001=metrics_s001_5m,s002=metrics_s002_5m`)。非空时进入多表模式 |
| `--default-table` | (空) | 兜底表,未在 mapping 中的 sysid 写入此表;不填则未知 sysid 数据被丢弃并计数 |
| `--starrocks-user` | `root` | StarRocks 用户名 |
| `--starrocks-password` | (空) | StarRocks 密码 |
| `--label-prefix` | `local_5m` | Stream Load Label 前缀,**每城必须唯一**(防 Label 冲突) |
| `--sr-batch-size` | `500` | 攒批行数上限,达到即 flush(HTTP 请求) |
| `--sr-batch-interval-ms` | `10000` | 攒批时间上限(ms),超时即 flush(防止窗口触发前积压) |

#### 11.3.5 DLQ 死信队列

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--dlq-enabled` | `true` | 写入 StarRocks 失败时是否投递到 DLQ |
| `--dlq-bootstrap-servers` | (回落 `kafka-brokers`) | DLQ Kafka broker 地址,为空时复用消费集群 |
| `--dlq-topic` | `prom.local.dlq.sr.5m` | DLQ topic(每城独立,**不按 sysid 拆分**) |

> **DLQ 消息格式**:每条 DLQ 消息携带 `table` 字段(目标 StarRocks 表名),重放工具据此按表分桶写入对应表。因此 DLQ topic 无需按 sysid 拆分,统一使用 `prom.<city>.dlq.sr.5m` 即可。

#### 11.3.6 Flink 窗口与容错

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--window-minutes` | `5` | tumbling event-time 窗口大小(分钟),**不要修改** |
| `--agg-parallelism` | `4` | 窗口聚合并行度,建议 = `source-parallelism` 避免 shuffle |
| `--checkpoint-path` | `file:///tmp/flink-checkpoints` | Checkpoint 存储路径,生产用 `hdfs://` 或 `s3://` |
| `--checkpoint-interval-ms` | `60000` | Checkpoint 间隔(ms),默认 60s |
| `--allowed-lateness-ms` | `30000` | 允许的事件时间乱序(ms),默认 30s |
| `--watermark-idleness-ms` | `60000` | watermark 空闲检测(ms),subtask 超过该时长无数据则标记 idle |

#### 11.3.7 S3 Checkpoint 配置(仅 `--checkpoint-path` 使用 `s3://` scheme 时生效)

> ⚠️ 本节参数只写入**作业级** Configuration,不适用于 standalone(session)集群的
> CheckpointCoordinator。JM 上创建 FileSystem 用的是集群级 `flink-conf.yaml`,
> 生产环境请按 §5.1 配置 S3 项并重启集群(见 §2.9.5),本节参数仅用于 local 模式调试。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--s3-access-key` | (空) | S3 Access Key。AWS IAM 用户、MinIO 或 Pacific 对象用户创建的 AK |
| `--s3-secret-key` | (空) | S3 Secret Key。与 access key 配对使用 |
| `--s3-endpoint` | (默认 AWS) | S3 endpoint 地址,**MinIO/Pacific 必须指定**,如 `http://minio.internal:9000`、`https://10.0.8.10:8443` |
| `--s3-region` | (默认 AWS) | 写入 `s3.region`,仅 `flink-s3-fs-presto` 实现识别;Hadoop S3A 实现请改用集群级 `s3.endpoint.region` |
| `--s3-path-style` | `false` | 是否使用 path-style access,**MinIO/Pacific 等 S3 兼容服务必须设为 `true`** |
| `--s3-ssl-enabled` | `true` | 写入 `s3.ssl.enabled`,Hadoop S3A 插件不识别该配置项,**实际不生效**;SSL 由 `--s3-endpoint` 的 `http://`/`https://` 决定 |
| `--s3-provider` | (空) | 写入 `s3.amazonaws.com.credentials.provider`,Hadoop S3A 插件不识别;建议直接用 AK/SK,不要依赖环境变量链 |

**MinIO 示例**:

```bash
--checkpoint-path s3://flink-checkpoints/agg5m-sz \
  --s3-endpoint http://minio.internal:9000 \
  --s3-access-key minioadmin \
  --s3-secret-key minioadminpassword \
  --s3-path-style true \
  --s3-ssl-enabled false
```

**AWS S3 示例**:

```bash
--checkpoint-path s3://my-flink-bucket/checkpoints/agg5m-bj \
  --s3-access-key AKIAXXXXXXXXXXXXXXXXX \
  --s3-secret-key xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx \
  --s3-region ap-beijing-1
```

> `Agg5mJob` 会在启动时检测 `checkpointPath` 是否以 `s3://` 开头,
> 自动将 S3 参数注入 Flink 作业级 Configuration。如果不使用 S3
> checkpoint,这些参数可以不传。

### 11.4 deploy/flink 目录资源清单

本仓库 `deploy/flink/` 预置了 Flink 集群部署所需的 S3 文件系统插件 JAR,
与 Flink 1.19.2 严格版本对应:

```
deploy/flink/
└── plugins/
    ├── s3-fs-hadoop/
    │   └── flink-s3-fs-hadoop-1.19.2.jar     # 推荐,Hadoop S3A 实现,30MB fat jar
    └── s3-fs-presto/
        └── flink-s3-fs-presto-1.19.2.jar     # 备选,Presto 实现,93MB fat jar
```

**S3 插件依赖组成**(flink-s3-fs-hadoop-1.19.2.jar fat jar 内部已包含):

| 依赖 | 版本 | 说明 |
|---|---|---|
| hadoop-aws | 3.3.x(随 Flink shaded) | Hadoop S3A 文件系统实现 |
| aws-java-sdk | 1.12.x | AWS SDK v1(用于 S3 客户端) |
| jackson-databind | 2.x | AWS SDK 依赖的 JSON 序列化 |
| httpclient | 4.x | AWS SDK 依赖的 HTTP 客户端 |
| netty | 4.x | HTTP 传输层 |
| joda-time | 2.x | AWS 签名时戳处理 |

> **注意**:以上所有依赖都已 shaded 进 flink-s3-fs-hadoop-1.19.2.jar,
> 部署时只需要拷贝这一个 JAR 到目标节点的 `plugins/s3-fs-hadoop/` 目录,
> 不需要额外下载其他 JAR。

### 11.5 S3 插件快速验证命令

集群部署完成后,在目标节点上执行以下命令验证 S3 插件是否正确安装:

```bash
# 1. 检查插件文件是否存在且目录结构正确
ls -la /appdata/flink/plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.19.2.jar
# 期望:文件存在,大小约 30MB

# 2. 检查 JAR 是否是 fat jar(关键:必须包含 AWS SDK)
jar tf /appdata/flink/plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.19.2.jar \
  | grep -c "com/amazonaws/services/s3/S3.class"
# 期望:输出 >= 1(包含 AWS SDK v1)

jar tf /appdata/flink/plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.19.2.jar \
  | grep -c "org/apache/hadoop/fs/s3a/S3AFileSystem.class"
# 期望:输出 >= 1(包含 Hadoop S3A 实现)

# 3. 验证 Flink 能识别 s3:// scheme(启动集群后在 JM 节点执行)
# 注意:standalone(session)模式下 S3 凭证必须已写入 flink-conf.yaml(§5.1),
# 作业级 --s3-* 参数不会参与 JM 的 FileSystem 初始化,仅可验证插件是否加载
/appdata/flink/bin/flink run -d \
  -c org.apache.flink.examples.java.wordcount.WordCount \
  /appdata/flink/examples/batch/WordCount.jar \
  --checkpoint-path s3://flink-checkpoints/flink-test/wordcount
# 提交成功且 checkpoint 能完成,说明插件加载 + 集群级 S3 配置均正常;
# 报 UnsupportedFileSystemSchemeException 说明插件缺失或未加载

# 4. 列出 S3 上的测试 checkpoint(使用 aws cli 或 mc;Pacific 需 --endpoint-url)
aws --endpoint-url https://10.0.8.10:8443 s3 ls s3://flink-checkpoints/flink-test/wordcount/
# 或 MinIO mc
mc ls myminio/flink-checkpoints/flink-test/wordcount/

# 5. 清理测试数据
aws --endpoint-url https://10.0.8.10:8443 s3 rm s3://flink-checkpoints/flink-test/ --recursive
```

### 11.6 常见问题排查(S3 相关)

| 现象 | 根因 | 解决方案 |
|---|---|---|
| `UnsupportedFileSystemSchemeException: scheme 's3'` | S3 文件系统插件未安装或目录结构错误 | 按 §2.8 安装 flink-s3-fs-hadoop,确保 JAR 在 `plugins/s3-fs-hadoop/` 子目录下 |
| `ClassNotFoundException: org.apache.hadoop.fs.s3a.S3AFileSystem` | S3 插件 JAR 被破坏或版本不匹配 | 重新从 deploy 目录拷贝对应版本的 JAR |
| `NoSuchMethodError: com.amazonaws.services.s3.AmazonS3` | 类加载器冲突(多份 AWS SDK) | 确保只装一个 S3 插件(hadoop 或 presto),不要同时装 |
| `403 AccessDenied` | AK/SK 错误或 bucket 权限不足 | 检查 s3.access-key / s3.secret-key,验证 bucket policy |
| `SignatureDoesNotMatch` | path-style 未开启,或节点时钟偏差超过 15 分钟 | 设置 `s3.path-style-access: true`;用 `chronyd` 校时 |
| `BucketNotFoundException` | MinIO/Pacific endpoint + path-style 配置问题 | 检查 `s3.endpoint` 是否正确,是否需要加端口(如 `http://minio:9000`) |
| Checkpoint 卡在 `IN_PROGRESS` | S3 endpoint 网络不通 | `telnet minio.internal 9000` 或 `curl http://minio.internal:9000/minio/health/live` |
| `s3://` 写入成功但恢复失败 | S3 插件和 Flink 版本不一致 | 确保 flink-s3-fs-hadoop-1.19.2.jar 与 Flink 主程序 1.19.2 完全对应 |
| **Checkpoint 初始化即失败**:`NoAuthWithAWSException: No AWS Credentials provided by ...` / `SdkClientException: Unable to load AWS credentials` | 凭证没写进 JM 实际加载的 flink-conf.yaml;或只通过作业级 `--s3-*` 注入(session 模式不生效);或只 export 了环境变量而 JM 进程未继承 | 把 AK/SK 写入**所有节点**的 flink-conf.yaml 后 `stop-cluster.sh && start-cluster.sh`(见 §2.9.5);若 AK/SK 已写入仍报错,显式指定 `s3.aws.credentials.provider: org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider` |
| `UnknownHostException: <bucket>.<endpoint>` | 未开启 path-style,请求被发往虚拟主机域名 | `s3.path-style-access: true` |
| 初始化阶段卡在 `getBucketRegion` / region 相关报错 | 未配置 `s3.endpoint.region`,S3A 正在探测 AWS 区域 | 设置非空 `s3.endpoint.region`(如 `cn-north-1`),并配 `fs.s3a.bucket.probe: 0` |
| `PKIX path building failed` / `SSLHandshakeException` | Pacific 使用自签/私有 CA 证书 | 把 CA 导入 JDK truststore 并配置 `javax.net.ssl.trustStore`(见 §2.9.4) |
| 大 state checkpoint 上传中断 | 单次请求超时或分片参数不匹配 | 调大 `fs.s3a.connection.request.timeout`,`fs.s3a.multipart.size` 用默认 64MB 即可 |

---

