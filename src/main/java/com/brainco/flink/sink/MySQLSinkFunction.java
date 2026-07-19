package com.brainco.flink.sink;

import com.brainco.flink.model.SleepStatistics;
import com.google.gson.Gson;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

/**
 * MySQL Sink函数
 */
public class MySQLSinkFunction extends RichSinkFunction<SleepStatistics> {
    private static final Logger LOG = LoggerFactory.getLogger(MySQLSinkFunction.class);
    private static final Gson GSON = new Gson();
    
    private final String jdbcUrl;
    private final String username;
    private final String password;
    
    private transient Connection connection;
    private transient PreparedStatement insertStmt;
    private transient PreparedStatement queryUserStmt;
    private transient PreparedStatement queryDeviceStmt;

    public MySQLSinkFunction(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // 加载MySQL驱动
        Class.forName("com.mysql.cj.jdbc.Driver");
        
        // 建立连接
        connection = DriverManager.getConnection(jdbcUrl, username, password);
        connection.setAutoCommit(false);
        
        LOG.info("MySQL连接建立成功: {}", jdbcUrl);
        
        // 准备查询用户ID的语句
        queryUserStmt = connection.prepareStatement(
            "SELECT id FROM users WHERE uid = ? LIMIT 1"
        );
        
        // 准备查询设备ID的语句
        queryDeviceStmt = connection.prepareStatement(
            "SELECT id FROM devices WHERE sn = ? LIMIT 1"
        );
        
        // 准备插入语句（使用ON DUPLICATE KEY UPDATE避免重复）
        String sql = "INSERT INTO sleep_reports (" +
            "record_id, user_id, device_id, report_date, " +
            "start_time, end_time, sleep_time, time_zone, " +
            "score, score_level, " +
            "total_duration, sleep_duration, onset_latency, " +
            "lightly_duration, deeply_duration, rem_duration, wake_up_duration, " +
            "wake_up_times, max_wake_up_duration, sleep_efficiency, " +
            "lightly_ratio, deeply_ratio, rem_ratio, wake_up_ratio, " +
            "turn_over_count, top_posture, " +
            "average_signal_quality, signal_quality_level, poor_signal_duration, " +
            "brain_activity_before, brain_activity_after, " +
            "brain_activity_improvement, brain_activity_improvement_rate, " +
            "suggestions, firmware, processed_at, data_version" +
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)" +
            " ON DUPLICATE KEY UPDATE " +
            "score = VALUES(score), " +
            "score_level = VALUES(score_level), " +
            "total_duration = VALUES(total_duration), " +
            "sleep_duration = VALUES(sleep_duration), " +
            "processed_at = VALUES(processed_at)";
        
        insertStmt = connection.prepareStatement(sql);
    }

    @Override
    public void invoke(SleepStatistics stats, Context context) throws Exception {
        try {
            // 查询用户ID
            Long userId = getUserId(stats.getUserId());
            if (userId == null) {
                LOG.warn("用户不存在，跳过: uid={}", stats.getUserId());
                return;
            }
            
            // 查询设备ID
            Long deviceId = getDeviceId(stats.getDeviceSn());
            if (deviceId == null) {
                LOG.warn("设备不存在，跳过: sn={}", stats.getDeviceSn());
                return;
            }
            
            // 设置参数
            int i = 1;
            insertStmt.setLong(i++, stats.getRecordId());
            insertStmt.setLong(i++, userId);
            insertStmt.setLong(i++, deviceId);
            insertStmt.setString(i++, stats.getReportDate());
            
            insertStmt.setLong(i++, stats.getStartTime());
            insertStmt.setLong(i++, stats.getEndTime());
            insertStmt.setObject(i++, stats.getSleepTime());
            insertStmt.setString(i++, stats.getTimeZone());
            
            insertStmt.setInt(i++, stats.getScore());
            insertStmt.setString(i++, stats.getScoreLevel());
            
            insertStmt.setInt(i++, stats.getTotalDuration());
            insertStmt.setInt(i++, stats.getSleepDuration());
            insertStmt.setInt(i++, stats.getOnsetLatency());
            insertStmt.setInt(i++, stats.getLightlyDuration());
            insertStmt.setInt(i++, stats.getDeeplyDuration());
            insertStmt.setInt(i++, stats.getRemDuration());
            insertStmt.setInt(i++, stats.getWakeUpDuration());
            
            insertStmt.setInt(i++, stats.getWakeUpTimes());
            insertStmt.setInt(i++, stats.getMaxWakeUpDuration());
            insertStmt.setObject(i++, stats.getSleepEfficiency());
            
            insertStmt.setObject(i++, stats.getLightlyRatio());
            insertStmt.setObject(i++, stats.getDeeplyRatio());
            insertStmt.setObject(i++, stats.getRemRatio());
            insertStmt.setObject(i++, stats.getWakeUpRatio());
            
            insertStmt.setObject(i++, stats.getTurnOverCount());
            insertStmt.setString(i++, stats.getTopPosture());
            
            insertStmt.setObject(i++, stats.getAverageSignalQuality());
            insertStmt.setString(i++, stats.getSignalQualityLevel());
            insertStmt.setObject(i++, stats.getPoorSignalDuration());
            
            insertStmt.setObject(i++, stats.getBrainActivityBefore());
            insertStmt.setObject(i++, stats.getBrainActivityAfter());
            insertStmt.setObject(i++, stats.getBrainActivityImprovement());
            insertStmt.setObject(i++, stats.getBrainActivityImprovementRate());
            
            insertStmt.setString(i++, GSON.toJson(stats.getSuggestions()));
            insertStmt.setString(i++, stats.getFirmware());
            insertStmt.setLong(i++, stats.getProcessedAt());
            insertStmt.setString(i++, stats.getDataVersion());
            
            // 执行插入
            insertStmt.executeUpdate();
            connection.commit();
            
            LOG.info("成功写入MySQL: recordId={}, score={}", stats.getRecordId(), stats.getScore());
            
        } catch (Exception e) {
            LOG.error("写入MySQL失败: recordId={}", stats.getRecordId(), e);
            connection.rollback();
            throw e;
        }
    }
    
    /**
     * 根据UID查询用户ID
     */
    private Long getUserId(String uid) throws Exception {
        queryUserStmt.setString(1, uid);
        ResultSet rs = queryUserStmt.executeQuery();
        if (rs.next()) {
            return rs.getLong("id");
        }
        return null;
    }
    
    /**
     * 根据SN查询设备ID
     */
    private Long getDeviceId(String sn) throws Exception {
        queryDeviceStmt.setString(1, sn);
        ResultSet rs = queryDeviceStmt.executeQuery();
        if (rs.next()) {
            return rs.getLong("id");
        }
        return null;
    }

    @Override
    public void close() throws Exception {
        super.close();
        
        if (insertStmt != null) {
            insertStmt.close();
        }
        if (queryUserStmt != null) {
            queryUserStmt.close();
        }
        if (queryDeviceStmt != null) {
            queryDeviceStmt.close();
        }
        if (connection != null) {
            connection.close();
        }
        
        LOG.info("MySQL连接已关闭");
    }
}
