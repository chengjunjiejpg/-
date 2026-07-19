package com.brainco.flink;

import com.brainco.flink.function.SleepStatisticsProcessFunction;
import com.brainco.flink.model.SleepRecord;
import com.brainco.flink.model.SleepStatistics;
import com.brainco.flink.sink.MySQLSinkFunction;
import com.google.gson.Gson;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Flink睡眠数据统计任务主类
 */
public class SleepStatisticsJob {
    private static final Logger LOG = LoggerFactory.getLogger(SleepStatisticsJob.class);
    private static final Gson GSON = new Gson();

    public static void main(String[] args) throws Exception {
        // 解析参数
        final String minioEndpoint = getParameter(args, "--minio.endpoint", "http://localhost:9000");
        final String minioBucket = getParameter(args, "--minio.bucket", "eeg-data");
        final String mysqlUrl = getParameter(args, "--mysql.url", "jdbc:mysql://localhost:3306/sleep_db");
        final String mysqlUser = getParameter(args, "--mysql.username", "root");
        final String mysqlPassword = getParameter(args, "--mysql.password", "password");

        LOG.info("========================================");
        LOG.info("启动Flink睡眠数据统计任务");
        LOG.info("MinIO Endpoint: {}", minioEndpoint);
        LOG.info("MinIO Bucket: {}", minioBucket);
        LOG.info("MySQL URL: {}", mysqlUrl);
        LOG.info("========================================");

        // 创建执行环境
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 设置并行度
        env.setParallelism(2);

        // 启用检查点（容错机制）
        env.enableCheckpointing(60000); // 每60秒一次检查点

        // 配置S3/MinIO访问
        configureS3Access(env, minioEndpoint);

        // 构建MinIO Source路径
        String s3Path = String.format("s3a://%s/sleep_records/", minioBucket);
        LOG.info("监听路径: {}", s3Path);

        // 创建文件源（监听MinIO新文件）
        FileSource<String> fileSource = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path(s3Path))
                .monitorContinuously(Duration.ofMinutes(1)) // 每分钟扫描一次新文件
                .build();

        // 创建数据流
        DataStream<String> rawStream = env.fromSource(
                fileSource,
                WatermarkStrategy.noWatermarks(),
                "Sleep Record Source"
        );

        // 解析JSON为SleepRecord对象
        DataStream<SleepRecord> recordStream = rawStream
                .map(line -> {
                    try {
                        // JSON可能是数组格式
                        if (line.trim().startsWith("[")) {
                            SleepRecord[] records = GSON.fromJson(line, SleepRecord[].class);
                            return records.length > 0 ? records[0] : null;
                        } else {
                            return GSON.fromJson(line, SleepRecord.class);
                        }
                    } catch (Exception e) {
                        LOG.error("解析JSON失败: {}", line, e);
                        return null;
                    }
                })
                .filter(record -> record != null && record.getStopped() != null && record.getStopped())
                .name("Parse JSON");

        // 按设备ID分组并进行统计计算
        DataStream<SleepStatistics> statisticsStream = recordStream
                .keyBy(SleepRecord::getSn)
                .process(new SleepStatisticsProcessFunction())
                .name("Calculate Statistics");

        // 写入MySQL
        statisticsStream.addSink(new MySQLSinkFunction(mysqlUrl, mysqlUser, mysqlPassword))
                .name("Write to MySQL");

        // 执行任务
        env.execute("Sleep Statistics Job");
    }

    /**
     * 配置S3/MinIO访问
     */
    private static void configureS3Access(StreamExecutionEnvironment env, String endpoint) {
        org.apache.flink.configuration.Configuration config = new org.apache.flink.configuration.Configuration();
        config.setString("s3.endpoint", endpoint);
        config.setString("s3.access-key", "minioadmin");
        config.setString("s3.secret-key", "minioadmin");
        config.setString("s3.path.style.access", "true");
    }

    /**
     * 获取命令行参数
     */
    private static String getParameter(String[] args, String key, String defaultValue) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(key)) {
                return args[i + 1];
            }
        }
        return defaultValue;
    }
}
