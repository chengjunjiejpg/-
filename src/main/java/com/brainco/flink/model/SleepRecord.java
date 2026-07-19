package com.brainco.flink.model;

import lombok.Data;

import java.io.Serializable;
import java.util.List;

/**
 * 睡眠记录数据模型（对应设备上传的JSON）
 */
@Data
public class SleepRecord implements Serializable {
    private static final long serialVersionUID = 1L;

    private Long record_id;
    private Long startTime;
    private Long endTime;
    private String firmware;
    private String sn;
    private String timeZone;
    private Boolean stopped;
    private String uid;
    private Integer stateCount;
    
    // 睡眠分期数据
    private List<Integer> states;
    private List<Integer> stateTimeOffsets;
    private Integer sleepTimeOffset;
    
    // EEG数据（通常为空）
    private List<Object> eegs;
    
    // CESM数据
    private List<Integer> cesms;
    private List<Integer> cesmTimeOffsets;
    
    // 信号质量
    private List<Integer> signals;
    private List<Integer> signalTimeOffsets;
    
    // 身体姿态
    private List<Integer> bodyPostures;
    private List<Integer> bodyPostureTimeOffsets;
    
    // 头部姿态
    private List<Integer> headPostures;
    private List<Integer> headPostureTimeOffsets;
    
    // 语音数据
    private List<Integer> voices;
    private List<String> voiceNames;
    private List<Integer> voiceTimeOffsets;
    
    // 计划数据
    private List<Object> plans;
    private List<Integer> planTimeOffsets;
    
    // 脑活动指数
    private Double brainActivityBefore;
    private Double brainActivityAfter;

    /**
     * 获取设备ID（使用序列号）
     */
    public String getDeviceId() {
        return this.sn;
    }
}
