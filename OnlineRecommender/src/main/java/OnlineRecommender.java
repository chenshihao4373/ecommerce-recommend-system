import com.google.gson.Gson;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;
import org.bson.Document;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class OnlineRecommender {

    private static final String PRODUCT_RATING_PREFIX = "PRODUCT_RATING_PREFIX:";

    private static final String DEFAULT_KAFKA_BOOTSTRAP = "192.168.178.128:9092";
    private static final String DEFAULT_KAFKA_TOPIC = "log_bury_topic";
    private static final String DEFAULT_KAFKA_GROUP_ID = "online-recommender";

    private static final String DEFAULT_MONGO_URI = "mongodb://192.168.178.128:27017/recommender";
    private static final String DEFAULT_MONGO_DB = "recommender";
    private static final String PRODUCT_RECS_COLLECTION = "ProductRecs";

    private static final String DEFAULT_REDIS_HOST = "192.168.178.128";
    private static final int DEFAULT_REDIS_PORT = 6379;
    private static final String REDIS_USER_RATING_PREFIX = "userId:";

    private static final String DEFAULT_MYSQL_URL =
            "jdbc:mysql://192.168.178.128:3306/spark"
                    + "?useSSL=false&serverTimezone=UTC&characterEncoding=utf8"
                    + "&allowPublicKeyRetrieval=true";
    private static final String DEFAULT_MYSQL_USER = "root";
    private static final String DEFAULT_MYSQL_PASSWORD = "CHANGE_ME";

    private static final int MAX_USER_RECENT_RATINGS = 20;
    private static final int MAX_SIM_PRODUCTS = 20;
    private static final int MAX_RECOMMENDATIONS = 20;
    private static final double SIMILARITY_THRESHOLD = 0.4D;

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(30_000L, CheckpointingMode.EXACTLY_ONCE);
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                env("CHECKPOINT_DIR", "file:///home/hadoop/flink-checkpoints/online-recommender"));
        env.getCheckpointConfig().setCheckpointTimeout(600_000L);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(10_000L);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // 使用Flink默认序列化（Kryo），避免Java序列化性能问题

        // ========== 适配Kafka 2.3.0：改用旧版消费者API ==========
        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", env("KAFKA_BOOTSTRAP", DEFAULT_KAFKA_BOOTSTRAP));
        kafkaProps.setProperty("group.id", env("KAFKA_GROUP_ID", DEFAULT_KAFKA_GROUP_ID));
        kafkaProps.setProperty("auto.offset.reset", "earliest");

        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
                env("KAFKA_TOPIC", DEFAULT_KAFKA_TOPIC),
                new SimpleStringSchema(),
                kafkaProps
        );
        // 任务启动从头消费所有历史消息
        kafkaConsumer.setStartFromEarliest();

        DataStream<String> lines = env.addSource(kafkaConsumer).name("kafka-rating-logs");
        // ======================================================

        DataStream<RatingEvent> ratings = lines
                .flatMap(new RatingLogParser())
                .name("parse-rating-log");

        DataStream<StreamRecs> recs = AsyncDataStream.unorderedWait(
                        ratings,
                        new RecallAsyncFunction(),
                        10,
                        TimeUnit.SECONDS,
                        100)
                .name("three-step-recall")
                .disableChaining();

        recs.addSink(new StreamRecsMySqlSink()).name("mysql-stream-recs");

        env.execute("OnlineRecommender");
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        return value.trim();
    }

    private static int envInt(String name, int defaultValue) {
        String value = System.getenv(name);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        return Integer.parseInt(value.trim());
    }

    public static class RatingLogParser extends RichFlatMapFunction<String, RatingEvent> {
        @Override
        public void flatMap(String line, Collector<RatingEvent> out) {
            if (line == null) {
                return;
            }
            int idx = line.indexOf(PRODUCT_RATING_PREFIX);
            if (idx < 0) {
                return;
            }

            String data = line.substring(idx + PRODUCT_RATING_PREFIX.length()).trim();
            String[] fields = data.split("\\|");
            if (fields.length < 4) {
                System.err.println("[OnlineRecommender] Bad rating log: " + line);
                return;
            }

            try {
                int userId = Integer.parseInt(fields[0].trim());
                int productId = Integer.parseInt(fields[1].trim());
                double score = Double.parseDouble(fields[2].trim());
                long timestamp = Long.parseLong(fields[3].trim());
                System.out.println("[ConsumeRating] userId:"+userId+",productId:"+productId+",score:"+score);
                out.collect(new RatingEvent(userId, productId, score, timestamp));
            } catch (NumberFormatException e) {
                System.err.println("[OnlineRecommender] Parse rating log failed: " + line);
            }
        }
    }

    public static class RecallAsyncFunction extends RichAsyncFunction<RatingEvent, StreamRecs> {

        private transient MongoClient mongoClient;
        private transient JedisPool jedisPool;
        private transient ExecutorService executor;
        private transient Map<Integer, Map<Integer, Double>> simMatrix;

        @Override
        public void open(Configuration parameters) {
            mongoClient = MongoClients.create(env("MONGO_URI", DEFAULT_MONGO_URI));
            JedisPoolConfig poolConfig = new JedisPoolConfig();
            poolConfig.setMaxTotal(20);
            poolConfig.setMaxIdle(8);
            jedisPool = new JedisPool(
                    poolConfig,
                    env("REDIS_HOST", DEFAULT_REDIS_HOST),
                    envInt("REDIS_PORT", DEFAULT_REDIS_PORT),
                    envInt("REDIS_TIMEOUT", 2_000));
            executor = Executors.newFixedThreadPool(envInt("RECALL_ASYNC_THREADS", 4));
            simMatrix = loadProductSimilarityMatrix();
            System.out.println("[OnlineRecommender] Product similarity matrix loaded: "
                    + simMatrix.size() + " products.");
        }

        @Override
        public void asyncInvoke(RatingEvent event, ResultFuture<StreamRecs> resultFuture) {
            CompletableFuture
                    .supplyAsync(() -> computeRecommendations(event), executor)
                    .thenAccept(result -> {
                        if (result == null || result.recs.isEmpty()) {
                            resultFuture.complete(Collections.emptyList());
                        } else {
                            resultFuture.complete(Collections.singleton(result));
                        }
                    })
                    .exceptionally(error -> {
                        System.err.println("[OnlineRecommender] Recall failed: " + error.getMessage());
                        resultFuture.complete(Collections.emptyList());
                        return null;
                    });
        }

        @Override
        public void close() {
            if (executor != null) {
                executor.shutdownNow();
            }
            if (jedisPool != null) {
                jedisPool.close();
            }
            if (mongoClient != null) {
                mongoClient.close();
            }
        }

        private Map<Integer, Map<Integer, Double>> loadProductSimilarityMatrix() {
            MongoDatabase database = mongoClient.getDatabase(env("MONGO_DB", DEFAULT_MONGO_DB));
            MongoCollection<Document> collection = database.getCollection(PRODUCT_RECS_COLLECTION);
            FindIterable<Document> documents = collection.find();

            Map<Integer, Map<Integer, Double>> matrix = new HashMap<>();
            for (Document document : documents) {
                Integer productId = document.getInteger("productId");
                if (productId == null) {
                    continue;
                }

                List<Document> recs = document.getList("recs", Document.class, Collections.emptyList());
                Map<Integer, Double> simMap = new HashMap<>();
                for (Document rec : recs) {
                    Integer recProductId = rec.getInteger("productId");
                    Double score = numberToDouble(rec.get("score"));
                    if (recProductId != null && score != null) {
                        simMap.put(recProductId, score);
                    }
                }
                matrix.put(productId, simMap);
            }
            if(matrix.isEmpty()){
                System.err.println("===== 严重警告：MongoDB ProductRecs 无商品相似度数据，不会生成任何推荐 =====");
            }
            return matrix;
        }

        private StreamRecs computeRecommendations(RatingEvent event) {
            try (Jedis jedis = jedisPool.getResource()) {
                String redisKey = REDIS_USER_RATING_PREFIX + event.userId;
                String ratingVal = event.productId + ":" + event.score;
                jedis.lpush(redisKey, ratingVal);
                jedis.ltrim(redisKey, 0, MAX_USER_RECENT_RATINGS - 1);
            }

            List<RatingPair> recentRatings;
            try (Jedis jedis = jedisPool.getResource()) {
                recentRatings = getUserRecentRatings(jedis, event.userId);
            }

            if (recentRatings.isEmpty()) {
                recentRatings.add(new RatingPair(event.productId, event.score));
            }

            Map<Integer, Double> currentProductSims = simMatrix.get(event.productId);
            if (currentProductSims == null || currentProductSims.isEmpty()) {
                return new StreamRecs(event.userId, Collections.emptyList());
            }

            Set<Integer> ratedProductIds = new HashSet<>();
            for (RatingPair rating : recentRatings) {
                ratedProductIds.add(rating.productId);
            }

            List<Map.Entry<Integer, Double>> candidates = new ArrayList<>();
            for (Map.Entry<Integer, Double> entry : currentProductSims.entrySet()) {
                if (!ratedProductIds.contains(entry.getKey())) {
                    candidates.add(entry);
                }
            }
            candidates.sort(Map.Entry.<Integer, Double>comparingByValue().reversed());
            if (candidates.size() > MAX_SIM_PRODUCTS) {
                candidates = candidates.subList(0, MAX_SIM_PRODUCTS);
            }

            List<ProductScore> scored = computeProductScores(candidates, recentRatings);
            if (scored.isEmpty()) {
                for (Map.Entry<Integer, Double> candidate : candidates) {
                    scored.add(new ProductScore(candidate.getKey(), candidate.getValue()));
                }
            }

            scored.sort(Comparator.comparingDouble((ProductScore p) -> p.score).reversed());
            if (scored.size() > MAX_RECOMMENDATIONS) {
                scored = scored.subList(0, MAX_RECOMMENDATIONS);
            }

            return new StreamRecs(event.userId, scored);
        }

        private List<RatingPair> getUserRecentRatings(Jedis jedis, int userId) {
            List<String> values = jedis.lrange(REDIS_USER_RATING_PREFIX + userId, 0, MAX_USER_RECENT_RATINGS - 1);
            List<RatingPair> ratings = new ArrayList<>();
            Set<Integer> seen = new HashSet<>();

            for (String value : values) {
                if (value == null) {
                    continue;
                }
                String[] fields = value.split(":");
                if (fields.length < 2) {
                    continue;
                }
                try {
                    int productId = Integer.parseInt(fields[0].trim());
                    double score = Double.parseDouble(fields[1].trim());
                    if (seen.add(productId)) {
                        ratings.add(new RatingPair(productId, score));
                    }
                } catch (NumberFormatException ignored) {
                }
            }
            return ratings;
        }

        private List<ProductScore> computeProductScores(
                List<Map.Entry<Integer, Double>> candidates,
                List<RatingPair> recentRatings) {
            List<ProductScore> result = new ArrayList<>();

            for (Map.Entry<Integer, Double> candidate : candidates) {
                int candidateProductId = candidate.getKey();
                double totalWeighted = 0.0D;
                int count = 0;
                int highCount = 0;
                int lowCount = 0;

                for (RatingPair recent : recentRatings) {
                    double sim = getSimScore(candidateProductId, recent.productId);
                    if (sim > SIMILARITY_THRESHOLD) {
                        totalWeighted += sim * recent.score;
                        count++;
                        if (recent.score > 3.0D) {
                            highCount++;
                        } else {
                            lowCount++;
                        }
                    }
                }

                if (count > 0) {
                    double baseScore = totalWeighted / count;
                    double finalScore = baseScore
                            + Math.log10(highCount + 1.0D)
                            - Math.log10(lowCount + 1.0D);
                    result.add(new ProductScore(candidateProductId, finalScore));
                }
            }
            return result;
        }

        private double getSimScore(int productId1, int productId2) {
            if (productId1 == productId2) {
                return 1.0D;
            }

            Map<Integer, Double> simMap = simMatrix.get(productId1);
            if (simMap != null && simMap.containsKey(productId2)) {
                return simMap.get(productId2);
            }

            simMap = simMatrix.get(productId2);
            if (simMap != null && simMap.containsKey(productId1)) {
                return simMap.get(productId1);
            }

            return 0.0D;
        }

        private Double numberToDouble(Object value) {
            if (value instanceof Number) {
                return ((Number) value).doubleValue();
            }
            return null;
        }
    }

    public static class StreamRecsMySqlSink extends RichSinkFunction<StreamRecs> {

        private transient Connection connection;
        private transient PreparedStatement upsertStatement;
        private transient Gson gson;

        @Override
        public void open(Configuration parameters) throws Exception {
            gson = new Gson();
            connect();
        }

        @Override
        public void invoke(StreamRecs value, Context context) throws Exception {
            if (value == null || value.recs == null || value.recs.isEmpty()) {
                return;
            }

            ensureConnected();
            upsertStatement.setInt(1, value.userId);
            upsertStatement.setString(2, gson.toJson(value.recs));
            upsertStatement.executeUpdate();
        }

        @Override
        public void close() throws Exception {
            if (upsertStatement != null) {
                upsertStatement.close();
            }
            if (connection != null) {
                connection.close();
            }
        }

        private void connect() throws Exception {
            connection = DriverManager.getConnection(
                    env("MYSQL_URL", DEFAULT_MYSQL_URL),
                    env("MYSQL_USER", DEFAULT_MYSQL_USER),
                    env("MYSQL_PASSWORD", DEFAULT_MYSQL_PASSWORD));

            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE IF NOT EXISTS stream_recs ("
                        + "user_id INT NOT NULL PRIMARY KEY,"
                        + "recs_json TEXT NOT NULL,"
                        + "updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP "
                        + "ON UPDATE CURRENT_TIMESTAMP"
                        + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
            }

            upsertStatement = connection.prepareStatement(
                    "INSERT INTO stream_recs(user_id, recs_json) VALUES(?, ?) "
                            + "ON DUPLICATE KEY UPDATE "
                            + "recs_json = VALUES(recs_json), "
                            + "updated_at = CURRENT_TIMESTAMP");
        }

        private void ensureConnected() throws Exception {
            if (connection == null || connection.isClosed()) {
                connect();
            }
        }
    }

}