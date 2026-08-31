package edu.neusoft.business.service;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.mongodb.MongoClient;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Sorts;
import edu.neusoft.business.model.domain.Product;
import edu.neusoft.business.model.recom.Recommendation;
import edu.neusoft.business.model.request.*;
import edu.neusoft.business.utils.Constant;
import org.bson.Document;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.sql.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.resps.Tuple;

/**
 * 推荐服务
 *
 * 从MongoDB/MySQL/Redis中读取各推荐算法计算好的结果，
 * 提供给REST API使用。
 *
 * @author yuxiang
 */
@Service
public class RecommenderService {

    @Autowired
    private MongoClient mongoClient;

    @Autowired
    private JedisPool jedisPool;

    @Autowired
    private ProductService productService;

    private final Gson gson = new Gson();

    /** MySQL连接串 */
    private static final String MYSQL_URL =
            "jdbc:mysql://127.0.0.1:3306/spark?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true";
    private static final String MYSQL_USER = "root";
    private static final String MYSQL_PASS = "CHANGE_ME";

    // =====================================================================
    // 以下方法读 MongoDB（离线推荐结果，Spark 写入）
    // =====================================================================

    /**
     * 获取热门推荐（近期评分最多的商品）
     */
    public List<Recommendation> getHotRecommendations(HotRecommendationRequest request) {
        MongoCollection<Document> collection = mongoClient
                .getDatabase(Constant.MONGODB_DATABASE)
                .getCollection(Constant.MONGODB_RATE_MORE_PRODUCTS_RECENTLY_COLLECTION);

        FindIterable<Document> documents = collection.find()
                .sort(Sorts.descending("yearmonth"))
                .limit(request.getSum());

        List<Recommendation> recommendations = new ArrayList<>();
        for (Document document : documents) {
            Object pidObj = document.get("productId");
            Integer productId = null;
            if (pidObj != null) {
                if (pidObj instanceof Integer) {
                    productId = (Integer) pidObj;
                } else {
                    productId = Integer.parseInt(pidObj.toString());
                }
            }
            recommendations.add(new Recommendation(productId, 0D));
        }
        return recommendations;
    }

    /**
     * 获取评分最多的商品（历史热门）
     */
    public List<Recommendation> getRateMoreRecommendations(RateMoreRecommendationRequest request) {
        MongoCollection<Document> collection = mongoClient
                .getDatabase(Constant.MONGODB_DATABASE)
                .getCollection(Constant.MONGODB_RATE_MORE_PRODUCTS_COLLECTION);

        FindIterable<Document> documents = collection.find()
                .sort(Sorts.descending("count"))
                .limit(request.getSum());

        List<Recommendation> recommendations = new ArrayList<>();
        for (Document document : documents) {
            Object pidObj = document.get("productId");
            Integer productId = null;
            if (pidObj != null) {
                if (pidObj instanceof Integer) {
                    productId = (Integer) pidObj;
                } else {
                    productId = Integer.parseInt(pidObj.toString());
                }
            }
            recommendations.add(new Recommendation(productId, 0D));
        }
        return recommendations;
    }

    /**
     * 获取基于物品的协同过滤推荐
     */
    public List<Recommendation> getItemCFRecommendations(ItemCFRecommendationRequest request) {
        MongoCollection<Document> collection = mongoClient
                .getDatabase(Constant.MONGODB_DATABASE)
                .getCollection(Constant.MONGODB_ITEMCF_COLLECTION);

        Document document = collection.find(new Document("productId", request.getId())).first();
        List<Recommendation> recommendations = new ArrayList<>();

        if (document != null) {
            ArrayList<Document> recs = document.get("recs", ArrayList.class);
            if (recs != null) {
                for (Document recDoc : recs) {
                    Object pidObj = recDoc.get("productId");
                    Integer productId = null;
                    if (pidObj != null) {
                        productId = Integer.parseInt(pidObj.toString());
                    }
                    recommendations.add(new Recommendation(
                            productId,
                            recDoc.getDouble("score")));
                }
            }
        }
        return recommendations;
    }

    /**
     * 获取基于内容的推荐
     */
    public List<Recommendation> getContentBasedRecommendations(ContentBasedRecommendationRequest request) {
        MongoCollection<Document> collection = mongoClient
                .getDatabase(Constant.MONGODB_DATABASE)
                .getCollection(Constant.MONGODB_CONTENTBASED_COLLECTION);

        Document document = collection.find(new Document("productId", request.getId())).first();
        List<Recommendation> recommendations = new ArrayList<>();

        if (document != null) {
            ArrayList<Document> recs = document.get("recs", ArrayList.class);
            if (recs != null) {
                for (Document recDoc : recs) {
                    Object pidObj = recDoc.get("productId");
                    Integer productId = null;
                    if (pidObj != null) {
                        productId = Integer.parseInt(pidObj.toString());
                    }
                    recommendations.add(new Recommendation(
                            productId,
                            recDoc.getDouble("score")));
                }
            }
        }
        return recommendations;
    }

    /**
     * 获取用户离线推荐（ALS）
     */
    public List<Recommendation> getCollaborativeFilteringRecommendations(UserRecommendationRequest request) {
        MongoCollection<Document> collection = mongoClient
                .getDatabase(Constant.MONGODB_DATABASE)
                .getCollection(Constant.MONGODB_USER_RECS_COLLECTION);

        Document document = collection.find(new Document("userId", request.getUserId())).first();
        List<Recommendation> recommendations = new ArrayList<>();

        if (document != null) {
            ArrayList<Document> recs = document.get("recs", ArrayList.class);
            if (recs != null) {
                for (Document recDoc : recs) {
                    Object pidObj = recDoc.get("productId");
                    Integer productId = null;
                    if (pidObj != null) {
                        productId = Integer.parseInt(pidObj.toString());
                    }
                    recommendations.add(new Recommendation(
                            productId,
                            recDoc.getDouble("score")));
                }
            }
        }
        return recommendations;
    }

    // =====================================================================
    // StreamRecs：已从 MongoDB 迁移到 MySQL（Flink OnlineRecommender 写入）
    // =====================================================================

    /**
     * 获取用户实时推荐（Flink实时更新 → MySQL）
     */
    public List<Recommendation> getStreamRecommendations(UserRecommendationRequest request) {
        List<Recommendation> recommendations = new ArrayList<>();
        String sql = "SELECT recs_json FROM stream_recs WHERE user_id = ?";
        try (Connection conn = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASS);
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, request.getUserId());
            ResultSet rs = ps.executeQuery();
            if (rs.next()) {
                String json = rs.getString("recs_json");
                // JSON格式: [{"productId": 101, "score": 0.85}, ...]
                List<Map<String, Object>> recsList = gson.fromJson(json,
                        new TypeToken<List<Map<String, Object>>>() {
                        }.getType());
                if (recsList != null) {
                    for (Map<String, Object> item : recsList) {
                        recommendations.add(new Recommendation(
                                ((Number) item.get("productId")).intValue(),
                                ((Number) item.get("score")).doubleValue()));
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("[StreamRecs] MySQL read error: " + e.getMessage());
        }
        return recommendations;
    }

    // =====================================================================
    // 以下方法读 Redis（使用连接池）
    // =====================================================================

    /**
     * 从Redis读取实时热门TopN（含商品名称、图片等详情）
     */
    public List<Map<String, Object>> getRealTimeHotProducts(int num) {
        List<Map<String, Object>> result = new ArrayList<>();
        try (Jedis jedis = jedisPool.getResource()) {
            List<Tuple> products = jedis.zrevrangeWithScores("realtime:hot", 0, num - 1);
            for (Tuple t : products) {
                int productId = Integer.parseInt(t.getElement());
                int count = (int) t.getScore();
                // 从MongoDB查询商品名称
                Product product = productService.findByProductId(productId);
                Map<String, Object> item = new HashMap<>();
                item.put("productId", productId);
                item.put("count", count);
                if (product != null) {
                    item.put("name", product.getName());
                    item.put("imageUrl", product.getImageUrl());
                    item.put("categories", product.getCategories());
                    item.put("tags", product.getTags());
                } else {
                    item.put("name", "商品#" + productId);
                }
                result.add(item);
            }
        }
        return result;
    }

    /**
     * 从MySQL读取数据质量指标
     */
    public List<Map<String, Object>> getQualityMetrics(int limit) {
        List<Map<String, Object>> result = new ArrayList<>();
        String sql = "SELECT metric_time, total_messages, parse_success, parse_fail FROM data_quality_metrics ORDER BY id DESC LIMIT ?";
        try (Connection conn = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASS);
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, limit);
            ResultSet rs = ps.executeQuery();
            while (rs.next()) {
                Map<String, Object> item = new HashMap<>();
                item.put("metric_time", rs.getString("metric_time"));
                item.put("total_messages", rs.getInt("total_messages"));
                item.put("parse_success", rs.getInt("parse_success"));
                item.put("parse_fail", rs.getInt("parse_fail"));
                result.add(item);
            }
        } catch (Exception e) {
            System.err.println("[QualityMetrics] Error: " + e.getMessage());
        }
        return result;
    }

    /**
     * 从Redis读取风控状态
     */
    public Map<String, Object> getRiskStatus() {
        Map<String, Object> result = new HashMap<>();
        try (Jedis jedis = jedisPool.getResource()) {
            Set<String> keys = jedis.keys("risk:user:*");
            result.put("total_flagged", keys.size());
            List<Map<String, String>> details = new ArrayList<>();
            for (String key : keys) {
                Map<String, String> item = new HashMap<>();
                item.put("userId", key.replace("risk:user:", ""));
                item.put("status", jedis.get(key));
                details.add(item);
            }
            result.put("details", details);
        }
        return result;
    }

    /**
     * 从Redis读取用户画像
     */
    public Map<String, Object> getUserProfile(int userId) {
        Map<String, Object> result = new HashMap<>();
        try (Jedis jedis = jedisPool.getResource()) {
            Map<String, String> profile = jedis.hgetAll("profile:user:" + userId);
            result.put("userId", userId);
            result.put("tags", profile);
        }
        return result;
    }
}