package edu.neusoft.business.ws;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

@Component
public class AdminDataScheduler {
    @Autowired
    private SimpMessagingTemplate template;
    @Autowired
    private edu.neusoft.business.service.RecommenderService recommenderService;

    @org.springframework.scheduling.annotation.Scheduled(fixedRate = 10000)
    public void pushOverview() {
        try {
            List<Map<String, Object>> metrics = recommenderService.getQualityMetrics(1);
            Map<String, Object> risk = recommenderService.getRiskStatus();
            List<Map<String, Object>> hot = recommenderService.getRealTimeHotProducts(1);
            Map<String, Object> data = new java.util.HashMap<>();
            if (metrics != null && !metrics.isEmpty()) {
                data.put("totalMessages", metrics.get(0).get("total_messages"));
                data.put("parseSuccess", metrics.get(0).get("parse_success"));
            }
            data.put("riskCount", risk.get("total_flagged"));
            data.put("hotCount", hot != null ? hot.size() : 0);
            template.convertAndSend("/topic/overview", data);
        } catch (Exception e) { /* ignore */ }
    }

    @org.springframework.scheduling.annotation.Scheduled(fixedRate = 30000)
    public void pushRealtimeHot() {
        try {
            List<Map<String, Object>> hot = recommenderService.getRealTimeHotProducts(10);
            template.convertAndSend("/topic/realtime-hot", hot);
        } catch (Exception e) { /* ignore */ }
    }
}
