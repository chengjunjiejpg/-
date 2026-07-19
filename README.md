# Flink睡眠数据统计任务

## 项目说明
基于Apache Flink的实时睡眠数据统计计算任务，从MinIO读取睡眠记录，进行统计分析后写入MySQL。

## 技术栈
- Apache Flink 1.18.1
- Java 8
- Gson（JSON解析）
- MySQL 8.0
- MinIO（S3兼容存储）

## 项目结构
```
flink_data_processing/
├── src/main/java/com/brainco/flink/
│   ├── SleepStatisticsJob.java              # 主任务类
│   ├── model/                                # 数据模型
│   │   ├── SleepRecord.java                 # 睡眠记录输入
│   │   └── SleepStatistics.java             # 统计结果输出
│   ├── function/                             # 处理函数
│   │   └── SleepStatisticsProcessFunction.java # 统计计算逻辑
│   └── sink/                                 # 输出
│       └── MySQLSinkFunction.java           # MySQL写入
└── pom.xml                                   # Maven配置
```

## 统计指标
任务会计算以下睡眠质量指标：

### 基础指标
- 总睡眠时长、实际睡眠时长、入睡延迟
- 浅睡、深睡、REM、清醒各阶段时长和占比
- 清醒次数、最长清醒时长
- 睡眠效率（深睡+REM占比）

### 高级指标
- 睡眠评分（0-100分）
- 评分等级（excellent/good/fair/poor）
- 翻身次数、主要睡姿
- 信号质量分析
- 脑活动改善指标
- 智能睡眠建议

## 编译打包
```bash
mvn clean package
```

生成的JAR文件：`target/sleep-statistics-flink-1.0.0.jar`

## 本地运行
```bash
# 启动Flink本地集群
$FLINK_HOME/bin/start-cluster.sh

# 提交任务
$FLINK_HOME/bin/flink run \
  -c com.brainco.flink.SleepStatisticsJob \
  target/sleep-statistics-flink-1.0.0.jar \
  --minio.endpoint http://localhost:9000 \
  --minio.bucket eeg-data \
  --mysql.url jdbc:mysql://localhost:3306/sleep_db \
  --mysql.username root \
  --mysql.password password
```

## 参数说明
| 参数 | 默认值 | 说明 |
|------|--------|------|
| --minio.endpoint | http://localhost:9000 | MinIO访问地址 |
| --minio.bucket | eeg-data | MinIO Bucket名称 |
| --mysql.url | jdbc:mysql://localhost:3306/sleep_db | MySQL连接URL |
| --mysql.username | root | MySQL用户名 |
| --mysql.password | password | MySQL密码 |

## 数据流说明
```
MinIO (sleep_records/) 
  → 读取JSON文件
  → 解析为SleepRecord对象
  → 过滤已结束的睡眠记录
  → 按设备ID分组
  → 统计计算（SleepStatisticsProcessFunction）
  → 写入MySQL (sleep_reports表)
```

## MinIO数据要求
数据存储路径：`s3a://eeg-data/sleep_records/{deviceId}/{date}/{timestamp}.json`

JSON格式示例：
```json
[{
  "record_id": 1766989105,
  "startTime": 1766989136000,
  "endTime": 1766989913000,
  "sn": "BCV51C317D2500088",
  "uid": "ff205540822a46c299514696d71b758b",
  "stopped": true,
  "states": [1,2,3,4,2,1],
  "stateTimeOffsets": [0,900,3600,7200,14400,21600],
  "sleepTimeOffset": 900,
  ...
}]
```

## MySQL表要求
确保以下表已创建：
- `users` - 用户表（uid字段）
- `devices` - 设备表（sn字段）
- `sleep_reports` - 睡眠报告表（主表）
- `sleep_stages` - 睡眠阶段明细表
- `posture_distribution` - 姿态分布表

执行 `数据库设计.sql` 创建表结构。

## 监控
访问Flink Web UI：http://localhost:8081

监控指标：
- 处理记录数
- 任务吞吐量
- 延迟情况
- 检查点状态

## 故障排查

### 1. MinIO连接失败
检查S3配置：
```java
s3.endpoint=http://localhost:9000
s3.access-key=minioadmin
s3.secret-key=minioadmin
s3.path.style.access=true
```

### 2. MySQL写入失败
- 检查用户和设备是否存在（uid、sn）
- 检查唯一键约束（user_id + device_id + report_date）
- 查看日志：`logs/flink-*.log`

### 3. JSON解析失败
- 确认JSON格式是否为数组 `[{...}]`
- 检查字段名是否匹配（如`record_id`而非`recordId`）

## 性能优化
1. 调整并行度：`env.setParallelism(4)`
2. 启用检查点：`env.enableCheckpointing(60000)`
3. 配置状态后端：RocksDB适合大状态场景
4. 按设备ID分区处理，提高并行效率

## 扩展功能
- [ ] 支持批量历史数据处理
- [ ] 接入Kafka实时数据流
- [ ] 写入Elasticsearch支持全文搜索
- [ ] 添加数据质量监控
- [ ] 支持睡眠阶段明细表写入

## 注意事项
1. 确保MinIO中sleep_records目录有数据
2. 确保MySQL中users和devices表有对应数据
3. Flink任务会持续运行，监听新文件（每分钟扫描）
4. 使用ON DUPLICATE KEY UPDATE避免重复数据
5. 大量历史数据建议使用批处理模式







## 说明

**因为睡眠报告已包含所有原始维度数据，Flink只是做二次加工统计。**

睡眠报告JSON包含的原始数据如下：

```json
{
  // 1. 睡眠分期（核心）
  "states": [1,2,3,4,2,3,4,1,...],           // 每30秒的睡眠状态
  "stateTimeOffsets": [0,30,60,90,...],      // 对应时间点
  
  // 2. 姿态数据
  "bodyPostures": [2,1,4,3,2,...],           // 身体姿态变化
  "bodyPostureTimeOffsets": [0,603,1205,...], // 姿态变化时刻
  
  // 3. 信号质量
  "signals": [0,0,1,2,1,0,...],              // 每30秒信号质量
  "signalTimeOffsets": [31,61,91,...],
  
  // 4. 脑活动
  "brainActivityBefore": 69.67,              // 睡前指数
  "brainActivityAfter": 92.33,               // 睡后指数
  
  // 5. 时间戳
  "startTime": 1766989136000,
  "endTime": 1766989913000,
  "sleepTimeOffset": 1200  // 入睡延迟（秒）
}
```

### Flink的计算逻辑（全是数据加工）

#### 1. 基础时长（遍历states数组）

```java
// 示例：states=[1,2,3,4,2,1], offsets=[0,30,60,90,120,150]
深睡时长 = (90-60) = 30秒  // stage=3的时长
浅睡时长 = (60-30) + (150-120) = 60秒  // stage=2的时长
```

#### 2. 占比（简单除法）

```java
深睡占比 = 深睡时长 / 总时长 × 100
```

#### 3. 清醒次数（状态切换计数）

```java
// states=[2,3,1,2,1,2] 清醒次数 = 2  // 第3个和第5个切换到1
```

### 4. 姿态分析（遍历bodyPostures）

```java
翻身次数 = 姿态变化次数 主要睡姿 = 持续时间最长的姿态
```

### 5. 评分（加权公式）

```java
score = 深睡占比×35% + REM占比×25% + 时长评分×20% - 清醒扣分×20%
```

### 6. 建议（规则引擎）

```java
if (入睡延迟 > 30分钟) {
    建议.add("入睡时间较长，建议睡前避免电子设备");
}
```

## 关键点

**设备AI已完成最难的部分**：

- ❌ Flink不需要：分析EEG波形 → 识别睡眠阶段（这是设备AI干的）
- ✅ Flink只需要：拿到分期结果 → 统计、聚合、评分、生成建议

**类比**：

- 设备AI = 老师批改试卷，给出每题得分
- Flink = 计算总分、平均分、排名、评语

**所以27项指标都是基于这5类原始数据的二次加工！**
