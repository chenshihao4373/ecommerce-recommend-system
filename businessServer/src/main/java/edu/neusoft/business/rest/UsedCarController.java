package edu.neusoft.business.rest;

import com.google.gson.Gson;
import org.springframework.web.bind.annotation.*;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.sql.*;
import java.util.*;

/**
 * 二手车数据分析 API
 */
@RestController
@RequestMapping("/rest/usedcar")
public class UsedCarController {

    private final Gson gson = new Gson();

    // ==================== MySQL 离线分析数据 ====================

    @GetMapping("/summary")
    public String getSummary() {
        return queryMySQL("SELECT * FROM used_car.data_summary LIMIT 1");
    }

    @GetMapping("/brands")
    public String getTopBrands(@RequestParam(defaultValue = "20") int limit) {
        List<Map<String, Object>> rows;
        try (Connection conn = getMySQLConn();
             PreparedStatement stmt = conn.prepareStatement(
                     "SELECT brand_name, car_count, avg_price_wan, avg_mileage_wan, avg_age_year " +
                             "FROM used_car.brand_stats ORDER BY car_count DESC LIMIT ?")) {
            stmt.setInt(1, limit);
            rows = resultSetToList(stmt.executeQuery());
        } catch (Exception e) { return "[]"; }
        return gson.toJson(rows);
    }

    @GetMapping("/cities")
    public String getTopCities(@RequestParam(defaultValue = "20") int limit) {
        List<Map<String, Object>> rows;
        try (Connection conn = getMySQLConn();
             PreparedStatement stmt = conn.prepareStatement(
                     "SELECT city_name, car_count, avg_price_wan, avg_mileage_wan, avg_age_year " +
                             "FROM used_car.city_stats ORDER BY car_count DESC LIMIT ?")) {
            stmt.setInt(1, limit);
            rows = resultSetToList(stmt.executeQuery());
        } catch (Exception e) { return "[]"; }
        return gson.toJson(rows);
    }

    @GetMapping("/price-distribution")
    public String getPriceDistribution() {
        List<Map<String, Object>> rows;
        try (Connection conn = getMySQLConn();
             Statement stmt = conn.createStatement()) {
            rows = resultSetToList(stmt.executeQuery(
                    "SELECT price_range, count, avg_price FROM used_car.price_distribution ORDER BY id"));
        } catch (Exception e) { return "[]"; }
        return gson.toJson(rows);
    }

    @GetMapping("/depreciation")
    public String getDepreciation() {
        List<Map<String, Object>> rows;
        try (Connection conn = getMySQLConn();
             Statement stmt = conn.createStatement()) {
            rows = resultSetToList(stmt.executeQuery(
                    "SELECT car_age_year, count, avg_price_wan FROM used_car.depreciation_analysis ORDER BY car_age_year"));
        } catch (Exception e) { return "[]"; }
        return gson.toJson(rows);
    }

    @GetMapping("/engine-stats")
    public String getEngineStats() {
        List<Map<String, Object>> rows;
        try (Connection conn = getMySQLConn();
             Statement stmt = conn.createStatement()) {
            rows = resultSetToList(stmt.executeQuery(
                    "SELECT engine_cat, count, avg_price FROM used_car.engine_stats ORDER BY count DESC LIMIT 10"));
        } catch (Exception e) { return "[]"; }
        return gson.toJson(rows);
    }

    @GetMapping("/price-alerts")
    public String getPriceAlerts() {
        List<Map<String, Object>> rows;
        try (Connection conn = getMySQLConn();
             Statement stmt = conn.createStatement()) {
            rows = resultSetToList(stmt.executeQuery(
                    "SELECT alert_msg, create_time FROM used_car.price_alerts ORDER BY id DESC LIMIT 20"));
        } catch (Exception e) { return "[]"; }
        return gson.toJson(rows);
    }

    // ==================== Redis 实时数据 ====================

    @GetMapping("/realtime-brands")
    public String getRealtimeBrands() {
        Map<String, Object> result = new LinkedHashMap<>();
        try (JedisPool pool = new JedisPool("127.0.0.1", 6379);
             Jedis jedis = pool.getResource()) {
            result.put("brands", jedis.zrevrangeWithScores("realtime:usedcar:brands", 0, 14));
            result.put("cities", jedis.zrevrangeWithScores("realtime:usedcar:cities", 0, 14));
            result.put("tps", jedis.get("realtime:usedcar:tps"));
            result.put("alerts", jedis.lrange("realtime:usedcar:alerts", 0, 9));
        }
        return gson.toJson(result);
    }

    // ==================== helper ====================

    private Connection getMySQLConn() throws SQLException {
        return DriverManager.getConnection(
                "jdbc:mysql://192.168.178.128:3306/used_car?useSSL=false&serverTimezone=UTC&characterEncoding=utf8",
                "root", "CHANGE_ME");
    }

    private List<Map<String, Object>> resultSetToList(ResultSet rs) throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<>();
        ResultSetMetaData meta = rs.getMetaData();
        while (rs.next()) {
            Map<String, Object> row = new LinkedHashMap<>();
            for (int i = 1; i <= meta.getColumnCount(); i++) {
                row.put(meta.getColumnLabel(i), rs.getObject(i));
            }
            rows.add(row);
        }
        return rows;
    }

    private String queryMySQL(String sql) {
        List<Map<String, Object>> rows;
        try (Connection conn = getMySQLConn();
             Statement stmt = conn.createStatement()) {
            rows = resultSetToList(stmt.executeQuery(sql));
        } catch (Exception e) { return "[]"; }
        return gson.toJson(rows);
    }
}
