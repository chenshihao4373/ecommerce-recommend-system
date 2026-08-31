import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;
import org.bson.Document;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * 用户画像实时更新
 * 评分后使用衰减加权更新用户对商品分类的偏好，存入Redis Hash
 *
 * 公式: newWeight = oldWeight * DECAY + score * LEARNING_RATE
 * DECAY=0.9: 旧行为影响持久
 * LEARNING_RATE=0.1: 新行为影响显著
 */
public class UserProfileUpdater {

    private static final String PRODUCT_RATING_PREFIX = "PRODUCT_RATING_PREFIX:";

    private static final String DEFAULT_KAFKA_BOOTSTRAP = "192.168.178.128:9092";
    private static final String DEFAULT_KAFKA_TOPIC = "log_bury_topic";
    private static final String DEFAULT_KAFKA_GROUP_ID = "user-profile-updater";

    private static final String DEFAULT_MONGO_URI = "mongodb://192.168.178.128:27017/recommender";
    private static final String DEFAULT_MONGO_DB = "recommender";

    private static final String DEFAULT_REDIS_HOST = "192.168.178.128";
    private static final int DEFAULT_REDIS_PORT = 6379;
    private static final String REDIS_PROFILE_PREFIX = "profile:user:";

    private static final double DECAY = 0.9;            // 衰减系数
    private static final double LEARNING_RATE = 0.1;    // 学习率
    private static final double SCORE_NORMALIZE = 5.0;  // 评分归一化(满分5分)

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(60_000L, CheckpointingMode.EXACTLY_ONCE);
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                env("CHECKPOINT_DIR", "file:///home/hadoop/flink-checkpoints/user-profile"));
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", env("KAFKA_BOOTSTRAP", DEFAULT_KAFKA_BOOTSTRAP));
        kafkaProps.setProperty("group.id", env("KAFKA_GROUP_ID", DEFAULT_KAFKA_GROUP_ID));
        kafkaProps.setProperty("auto.offset.reset", "latest");

        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
                env("KAFKA_TOPIC", DEFAULT_KAFKA_TOPIC),
                new SimpleStringSchema(),
                kafkaProps);
        kafkaConsumer.setStartFromLatest();

        DataStream<String> lines = env.addSource(kafkaConsumer).name("kafka-source");

        lines.flatMap(new ProfileUpdateFunction()).name("profile-update");

        env.execute("UserProfileUpdater");
    }

    /**
     * 核心画像更新逻辑(直接在FlatMap里完成，包含MongoDB查商品分类+Redis写画像)
     */
    public static class ProfileUpdateFunction
            extends org.apache.flink.api.common.functions.RichFlatMapFunction<String, String> {

        private transient MongoClient mongoClient;
        private transient JedisPool jedisPool;
        private transient Map<Integer, List<String>> productCategoryCache; // productId → categories

        @Override
        public void open(Configuration parameters) {
            // MongoDB连接
            mongoClient = MongoClients.create(env("MONGO_URI", DEFAULT_MONGO_URI));

            // Redis连接
            JedisPoolConfig poolConfig = new JedisPoolConfig();
            poolConfig.setMaxTotal(10);
            poolConfig.setMaxIdle(5);
            jedisPool = new JedisPool(poolConfig,
                    env("REDIS_HOST", DEFAULT_REDIS_HOST),
                    envInt("REDIS_PORT", DEFAULT_REDIS_PORT),
                    envInt("REDIS_TIMEOUT", 5000));

            // 加载商品分类缓存
            productCategoryCache = loadProductCategories();
            System.out.println("[UserProfile] Product category cache loaded: "
                    + productCategoryCache.size() + " products.");
        }

        @Override
        public void flatMap(String line, Collector<String> out) {
            int idx = line.indexOf(PRODUCT_RATING_PREFIX);
            if (idx < 0) return;
            String data = line.substring(idx + PRODUCT_RATING_PREFIX.length()).trim();
            String[] fields = data.split("\\|");
            if (fields.length < 4) return;

            try {
                int userId = Integer.parseInt(fields[0].trim());
                int productId = Integer.parseInt(fields[1].trim());
                double score = Double.parseDouble(fields[2].trim());

                // 查找商品分类
                List<String> categories = productCategoryCache.getOrDefault(productId, null);
                if (categories == null || categories.isEmpty()) {
                    return; // 无分类信息，跳过
                }

                // 归一化评分(0~1)
                double normalizedScore = Math.min(score / SCORE_NORMALIZE, 1.0);

                // 更新Redis用户画像
                try (Jedis jedis = jedisPool.getResource()) {
                    String key = REDIS_PROFILE_PREFIX + userId;

                    for (String category : categories) {
                        // 每个一级、二级分类都更新
                        String[] parts = category.split("\\|");
                        for (String cat : parts) {
                            cat = cat.trim();
                            if (cat.isEmpty()) continue;

                            String oldVal = jedis.hget(key, cat);
                            double oldWeight = 0.0;
                            if (oldVal != null) {
                                oldWeight = Double.parseDouble(oldVal);
                            }

                            // 衰减加权公式
                            double newWeight = oldWeight * DECAY + normalizedScore * LEARNING_RATE;

                            // 限制在[0, 1]范围
                            newWeight = Math.max(0.0, Math.min(1.0, newWeight));

                            jedis.hset(key, cat, String.format("%.4f", newWeight));
                        }
                    }

                    System.out.println("[UserProfile] Updated profile for userId=" + userId
                            + " productId=" + productId + " categories=" + categories);
                    out.collect("OK:" + userId);
                }
            } catch (Exception e) {
                System.err.println("[UserProfile] Error: " + e.getMessage());
            }
        }

        @Override
        public void close() {
            if (jedisPool != null) jedisPool.close();
            if (mongoClient != null) mongoClient.close();
        }

        /**
         * 从MongoDB Product集合加载所有商品的categories字段
         */
        private Map<Integer, List<String>> loadProductCategories() {
            Map<Integer, List<String>> cache = new HashMap<>();
            try {
                MongoDatabase db = mongoClient.getDatabase(env("MONGO_DB", DEFAULT_MONGO_DB));
                MongoCollection<Document> collection = db.getCollection("Product");
                FindIterable<Document> docs = collection.find()
                        .projection(new Document("productId", 1).append("categories", 1));

                for (Document doc : docs) {
                    Integer productId = doc.getInteger("productId");
                    String categories = doc.getString("categories");
                    if (productId != null && categories != null && !categories.isEmpty()) {
                        cache.put(productId, Arrays.asList(categories));
                    }
                }
                System.out.println("[UserProfile] Loaded " + cache.size() + " products with categories.");
            } catch (Exception e) {
                System.err.println("[UserProfile] Failed to load product categories: " + e.getMessage());
            }
            return cache;
        }
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return (value == null || value.trim().isEmpty()) ? defaultValue : value.trim();
    }

    private static int envInt(String name, int defaultValue) {
        String value = System.getenv(name);
        return (value == null || value.trim().isEmpty()) ? defaultValue : Integer.parseInt(value.trim());
    }
}
