package com.brainco.flink.function;

import com.brainco.flink.model.SleepRecord;
import com.brainco.flink.model.SleepStatistics;
import lombok.Data;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.SimpleDateFormat;
import java.util.*;

/**
 * 睡眠统计处理函数
 */
public class SleepStatisticsProcessFunction
        extends KeyedProcessFunction<String, SleepRecord, SleepStatistics> {

    private static final Logger LOG = LoggerFactory.getLogger(SleepStatisticsProcessFunction.class);

    @Override
    public void processElement(SleepRecord record, Context ctx, Collector<SleepStatistics> out) throws Exception {
        try {
            LOG.info("处理睡眠记录: recordId={}, sn={}", record.getRecord_id(), record.getSn());

            SleepStatistics stats = new SleepStatistics();

            // 1. 计算总睡眠时长
            int totalDuration = (int) ((record.getEndTime() - record.getStartTime()) / 1000);
            stats.setTotalDuration(totalDuration);

            // 2. 计算各阶段时长
            Map<Integer, Integer> stageDurations = calculateStageDurations(
                    record.getStates(),
                    record.getStateTimeOffsets()
            );
            int lightlyDuration = stageDurations.getOrDefault(2, 0);
            int deeplyDuration = stageDurations.getOrDefault(3, 0);
            int remDuration = stageDurations.getOrDefault(4, 0);
            int wakeUpDuration = stageDurations.getOrDefault(1, 0);

            stats.setLightlyDuration(lightlyDuration);
            stats.setDeeplyDuration(deeplyDuration);
            stats.setRemDuration(remDuration);
            stats.setWakeUpDuration(wakeUpDuration);

            // 3. 计算各阶段占比
            if (totalDuration > 0) {
                stats.setLightlyRatio((double) lightlyDuration / totalDuration * 100);
                stats.setDeeplyRatio((double) deeplyDuration / totalDuration * 100);
                stats.setRemRatio((double) remDuration / totalDuration * 100);
                stats.setWakeUpRatio((double) wakeUpDuration / totalDuration * 100);
            }

            // 4. 计算实际睡眠时长（除去清醒）
            int sleepDuration = totalDuration - wakeUpDuration;
            stats.setSleepDuration(sleepDuration);

            // 5. 计算睡眠效率
            if (totalDuration > 0) {
                stats.setSleepEfficiency((double) (deeplyDuration + remDuration) / totalDuration * 100);
            }

            // 6. 计算清醒次数
            int wakeUpTimes = countStateChanges(record.getStates(), 1);
            stats.setWakeUpTimes(wakeUpTimes);

            // 7. 计算最长清醒时长
            stats.setMaxWakeUpDuration(calculateMaxWakeUpDuration(
                    record.getStates(),
                    record.getStateTimeOffsets()
            ));

            // 8. 计算入睡时长
            if (record.getSleepTimeOffset() != null && record.getSleepTimeOffset() > 0) {
                stats.setOnsetLatency(record.getSleepTimeOffset());
                stats.setSleepTime(record.getStartTime() + record.getSleepTimeOffset() * 1000L);
            } else {
                stats.setOnsetLatency(-1);
            }

            // 9. 计算姿态分析
            if (record.getBodyPostures() != null && !record.getBodyPostures().isEmpty()) {
                PostureAnalysis postureAnalysis = analyzePosture(
                        record.getBodyPostures(),
                        record.getBodyPostureTimeOffsets()
                );
                stats.setTurnOverCount(postureAnalysis.getTurnOverCount());
                stats.setTopPosture(postureAnalysis.getTopPosture());
                stats.setPostureDistribution(postureAnalysis.getDistribution());
            }

            // 10. 计算信号质量
            if (record.getSignals() != null && !record.getSignals().isEmpty()) {
                SignalQuality signalQuality = analyzeSignalQuality(
                        record.getSignals(),
                        record.getSignalTimeOffsets()
                );
                stats.setAverageSignalQuality(signalQuality.getAverageQuality());
                stats.setSignalQualityLevel(signalQuality.getQualityLevel());
                stats.setPoorSignalDuration(signalQuality.getPoorDuration());
            }

            // 11. 计算脑活动改善
            if (record.getBrainActivityBefore() != null && record.getBrainActivityAfter() != null) {
                double before = record.getBrainActivityBefore();
                double after = record.getBrainActivityAfter();
                double improvement = after - before;
                double improvementRate = (improvement / before) * 100;

                stats.setBrainActivityBefore(before);
                stats.setBrainActivityAfter(after);
                stats.setBrainActivityImprovement(improvement);
                stats.setBrainActivityImprovementRate(improvementRate);
            }

            // 12. 计算睡眠评分
            int score = calculateSleepScore(stats);
            stats.setScore(score);
            stats.setScoreLevel(getScoreLevel(score));

            // 13. 生成智能建议
            stats.setSuggestions(generateSuggestions(stats));

            // 14. 设置元数据
            stats.setRecordId(record.getRecord_id());
            stats.setDeviceId(record.getSn());
            stats.setDeviceSn(record.getSn());
            stats.setUserId(record.getUid());
            stats.setStartTime(record.getStartTime());
            stats.setEndTime(record.getEndTime());
            stats.setTimeZone(record.getTimeZone());
            stats.setFirmware(record.getFirmware());
            stats.setProcessedAt(System.currentTimeMillis());
            stats.setReportDate(extractDate(record.getStartTime()));
            stats.setDataVersion("1.0");

            LOG.info("统计完成: score={}, duration={}秒", score, totalDuration);
            out.collect(stats);

        } catch (Exception e) {
            LOG.error("处理睡眠记录失败: recordId={}", record.getRecord_id(), e);
        }
    }

    /**
     * 计算各阶段持续时长
     */
    private Map<Integer, Integer> calculateStageDurations(List<Integer> states, List<Integer> offsets) {
        Map<Integer, Integer> durations = new HashMap<>();

       if(states == null || offsets == null || states.isEmpty()){
           return durations;
       }

        for (int i = 0; i < states.size(); i++) {
              int stage = states.get(i);
              int duration;
              if(i< states.size()-1){
                  duration = offsets.get(i+1)- offsets.get(i);
              }else {
                  duration = 30;
              }
              durations.merge(stage,duration,Integer::sum);
        }
        return durations;
    }

       

    /**
     * 计算睡眠评分 (0-100)
     */                                    
    private int calculateSleepScore(SleepStatistics stats) {
        int totalDuration = stats.getTotalDuration();
        if (totalDuration == 0) return 0;


        int deepSleep = stats.getDeeplyDuration();
        int remSleep = stats.getRemDuration();
        int wakeUpTimes = stats.getWakeUpTimes();
        int sleepDuration = stats.getSleepDuration();


        // 深睡比例权重35%
        double deepRatio = (double) deepSleep / totalDuration;
        int deepScore = (int) (deepRatio * 100 * 0.35);

        // REM比例权重25%
        double remRatio = (double) remSleep / totalDuration;
        int remScore = (int) (remRatio * 100 * 0.25);

        // 总睡眠时长评分20%（6-8小时最佳）
        int durationHours = sleepDuration / 3600;
        int durationScore = 0;
        if (durationHours >= 6 && durationHours <= 8) {
            durationScore = 20;
        } else if (durationHours >= 5 && durationHours < 6) {
            durationScore = 15;
        } else if (durationHours > 8 && durationHours <= 9) {
            durationScore = 15;
        } else if (durationHours >= 4 && durationHours < 5) {
            durationScore = 10;
        }

        // 清醒次数扣分20%
        int wakeUpPenalty = Math.min(wakeUpTimes * 5, 20);
        int wakeUpScore = 20 - wakeUpPenalty;

        return Math.min(100, deepScore + remScore + durationScore + wakeUpScore);
    }

    /**
     * 获取评分等级
     */
    private String getScoreLevel(int score) {
        if (score >= 90) return "excellent";
        if (score >= 75) return "good";
        if (score >= 60) return "fair";
        return "poor";
    }

    /**
     * 计算清醒次数
     */
    private int countStateChanges(List<Integer> states, int targetState) {
        if (states == null || states.size() <= 1) return 0;

        int count = 0;
        for (int i = 1; i < states.size(); i++) {
            if (states.get(i) == targetState && states.get(i - 1) != targetState) {
                count++;
            }
        }
        return count;
    }

    /**
     * 计算最长清醒时长
     */
    private int calculateMaxWakeUpDuration(List<Integer> states, List<Integer> offsets) {
        if (states == null || offsets == null || states.isEmpty()) return 0;

        int maxDuration = 0;
        int currentDuration = 0;

        for (int i = 0; i < states.size(); i++) {
            if (states.get(i) == 1) {
                int duration;
                if (i < states.size() - 1) {
                    duration = offsets.get(i + 1) - offsets.get(i);
                } else {
                    duration = 30;
                }
                currentDuration += duration;
                maxDuration = Math.max(maxDuration, currentDuration);
            } else {
                currentDuration = 0;
            }
        }
        return maxDuration;
    }

    /**
     * 姿态分析
     */
    private PostureAnalysis analyzePosture(List<Integer> postures, List<Integer> offsets) {
        PostureAnalysis analysis = new PostureAnalysis();

        // 计算翻身次数
        int turnOverCount = 0;
        for (int i = 1; i < postures.size(); i++) {
            if (!postures.get(i).equals(postures.get(i - 1))) {
                turnOverCount++;
            }
        }
        analysis.setTurnOverCount(turnOverCount);

        // 统计各姿态时长
        Map<Integer, Integer> postureDurations = new HashMap<>();
        for (int i = 0; i < postures.size(); i++) {
            int posture = postures.get(i);
            int duration;
            if (i < postures.size() - 1) {
                duration = offsets.get(i + 1) - offsets.get(i);
            } else {
                duration = 30;
            }
            postureDurations.merge(posture, duration, Integer::sum);
        }

        // 找出主要睡姿
        int maxDuration = 0;
        int topPostureCode = 0;
        for (Map.Entry<Integer, Integer> entry : postureDurations.entrySet()) {
            if (entry.getValue() > maxDuration) {
                maxDuration = entry.getValue();
                topPostureCode = entry.getKey();
            }
        }
        analysis.setTopPosture(getPostureName(topPostureCode));

        // 计算各姿态占比
        int totalDuration = postureDurations.values().stream().mapToInt(Integer::intValue).sum();
        Map<String, Double> distribution = new HashMap<>();
        for (Map.Entry<Integer, Integer> entry : postureDurations.entrySet()) {
            String postureName = getPostureName(entry.getKey());
            double percentage = totalDuration > 0 ? (double) entry.getValue() / totalDuration * 100 : 0;
            distribution.put(postureName, percentage);
        }
        analysis.setDistribution(distribution);

        return analysis;
    }

    /**
     * 姿态编码转名称
     */
    private String getPostureName(int code) {
        switch (code) {
            case 1: return "supine";
            case 2: return "left";
            case 3: return "right";
            case 4: return "prone";
            default: return "unknown";
        }
    }

    /**
     * 信号质量分析
     */
    private SignalQuality analyzeSignalQuality(List<Integer> signals, List<Integer> offsets) {
        SignalQuality quality = new SignalQuality();

        if (signals == null || signals.isEmpty()) {
            quality.setAverageQuality(0.0);
            quality.setQualityLevel("excellent");
            quality.setPoorDuration(0);
            return quality;
        }

        // 计算平均信号质量
        double avgQuality = signals.stream()
                .mapToInt(Integer::intValue)
                .average()
                .orElse(0.0);
        quality.setAverageQuality(avgQuality);

        // 设置质量等级
        if (avgQuality < 0.5) {
            quality.setQualityLevel("excellent");
        } else if (avgQuality < 1.5) {
            quality.setQualityLevel("good");
        } else if (avgQuality < 2.5) {
            quality.setQualityLevel("fair");
        } else {
            quality.setQualityLevel("poor");
        }

        // 计算信号差的持续时长
        int poorDuration = 0;
        for (int i = 0; i < signals.size(); i++) {
            if (signals.get(i) >= 2) {
                int duration;
                if (i < signals.size() - 1 && offsets != null && i + 1 < offsets.size()) {
                    duration = offsets.get(i + 1) - offsets.get(i);
                } else {
                    duration = 30;
                }
                poorDuration += duration;
            }
        }
        quality.setPoorDuration(poorDuration);

        return quality;
    }

    /**
     * 生成智能建议
     */
    private List<String> generateSuggestions(SleepStatistics stats) {
        List<String> suggestions = new ArrayList<>();

        // 入睡建议
        if (stats.getOnsetLatency() < 0) {
            suggestions.add("设备未检测到入睡，建议睡前保持情绪平静");
        } else if (stats.getOnsetLatency() > 1800) {
            suggestions.add("入睡时间较长，建议睡前1小时避免使用电子设备");
        } else if (stats.getOnsetLatency() < 300) {
            suggestions.add("入睡速度很快，睡眠质量良好");
        }

        // 睡眠时长建议
        int sleepHours = stats.getSleepDuration() / 3600;
        if (sleepHours < 6) {
            suggestions.add("睡眠时长过短，建议保持至少6-8小时睡眠");
        } else if (sleepHours > 9) {
            suggestions.add("睡眠时长偏长，可能影响日间精力");
        }

        // 深睡建议
        double deepRatio = stats.getDeeplyRatio() != null ? stats.getDeeplyRatio() : 0;
        if (deepRatio < 15) {
            suggestions.add("深睡比例偏低，建议睡前避免饮酒和咖啡因");
        } else if (deepRatio > 25) {
            suggestions.add("深睡比例较好，继续保持规律作息");
        }

        // 清醒建议
        if (stats.getWakeUpTimes() > 5) {
            suggestions.add("夜间清醒次数较多，建议检查睡眠环境（温度、噪音、光线）");
        }

        // 默认建议
        if (suggestions.isEmpty()) {
            suggestions.add("睡眠质量良好，继续保持健康的睡眠习惯");
        }

        return suggestions;
    }

    /**
     * 提取日期
     */
    private String extractDate(Long timestamp) {
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
        return sdf.format(new Date(timestamp));
    }

    /**
     * 姿态分析结果
     */
    @Data
    public static class PostureAnalysis {
        private int turnOverCount;
        private String topPosture;
        private Map<String, Double> distribution;
    }

    /**
     * 信号质量
     */
    @Data
    public static class SignalQuality {
        private double averageQuality;
        private String qualityLevel;
        private int poorDuration;
    }
}