package com.brainco.flink.model;

import lombok.Data;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * 睡眠统计结果模型
 */
@Data
public class SleepStatistics implements Serializable {
    private static final long serialVersionUID = 1L;

    // 基本信息
    private Long recordId;
    private String deviceId;
    private String deviceSn;
    private String userId;
    private String reportDate;
    
    // 时间信息
    private Long startTime;
    private Long endTime;
    private Long sleepTime;
    private String timeZone;
    
    // 综合评分
    private Integer score;
    private String scoreLevel;
    
    // 睡眠时长统计（秒）
    private Integer totalDuration;
    private Integer sleepDuration;
    private Integer onsetLatency;
    private Integer lightlyDuration;
    private Integer deeplyDuration;
    private Integer remDuration;
    private Integer wakeUpDuration;
    
    // 睡眠质量指标
    private Integer wakeUpTimes;
    private Integer maxWakeUpDuration;
    private Double sleepEfficiency;
    
    // 各阶段占比（%）
    private Double lightlyRatio;
    private Double deeplyRatio;
    private Double remRatio;
    private Double wakeUpRatio;
    
    // 姿态分析
    private Integer turnOverCount;
    private String topPosture;
    private Map<String, Double> postureDistribution;
    
    // 信号质量
    private Double averageSignalQuality;
    private String signalQualityLevel;
    private Integer poorSignalDuration;
    
    // 脑活动指数
    private Double brainActivityBefore;
    private Double brainActivityAfter;
    private Double brainActivityImprovement;
    private Double brainActivityImprovementRate;
    
    // 建议
    private List<String> suggestions;
    
    // 元数据
    private String firmware;
    private Long processedAt;
    private String dataVersion;
}
