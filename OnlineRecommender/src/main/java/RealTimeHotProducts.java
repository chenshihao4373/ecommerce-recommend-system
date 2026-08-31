import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 实时热门商品统计 - 简化版
 * 每1分钟翻滚窗口统计评分次数，Top-N存入Redis ZSet
 */
public class RealTimeHotProducts {

    private static final String PRODUCT_RATING_PREFIX = "PRODUCT_RATING_PREFIX:";

    private static final String DEFAULT_KAFKA_BOOTSTRAP = "192.168.178.128:9092";
    private static final String DEFAULT_KAFKA_TOPIC = "log_bury_topic";
    private static final String DEFAULT_KAFKA_GROUP_ID = "realtime-hot-products-v2";

    private static final String DEFAULT_REDIS_HOST = "192.168.178.128";
    private static final int DEFAULT_REDIS_PORT = 6379;
    private static final String REDIS_KEY_REALTIME_HOT = "realtime:hot";

    private static final int TOP_N = 20;

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(60_000L, CheckpointingMode.EXACTLY_ONCE);
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                env("CHECKPOINT_DIR", "file:///home/hadoop/flink-checkpoints/realtime-hot"));
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", env("KAFKA_BOOTSTRAP", DEFAULT_KAFKA_BOOTSTRAP));
        kafkaProps.setProperty("group.id", env("KAFKA_GROUP_ID", DEFAULT_KAFKA_GROUP_ID));
        kafkaProps.setProperty("auto.offset.reset", "latest");

        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
                env("KAFKA_TOPIC", DEFAULT_KAFKA_TOPIC), new SimpleStringSchema(), kafkaProps);
        kafkaConsumer.setStartFromLatest();

        DataStream<String> lines = env.addSource(kafkaConsumer).name("kafka-source");

        // 解析评分 → (productId, 1)，每60秒翻滚窗口统计 → 写入Redis
        lines.flatMap((String line, Collector<int[]> out) -> {
                    int idx = line.indexOf(PRODUCT_RATING_PREFIX);
                    if (idx < 0) return;
                    String data = line.substring(idx + PRODUCT_RATING_PREFIX.length()).trim();
                    String[] fields = data.split("\\|");
                    if (fields.length >= 4) {
                        try {
                            int productId = Integer.parseInt(fields[1].trim());
                            out.collect(new int[]{productId, 1});
                        } catch (NumberFormatException ignored) {}
                    }
                }).returns(int[].class)
                .name("parse-ratings")
                .windowAll(TumblingProcessingTimeWindows.of(Time.seconds(60)))
                .process(new HotCounterFunction())
                .name("hot-counter")
                .addSink(new RedisHotSink())
                .name("redis-hot-sink");

        env.execute("RealTimeHotProducts");
    }

    /**
     * 翻滚窗口内统计所有商品的评分次数
     */
    public static class HotCounterFunction
            extends ProcessAllWindowFunction<int[], String, TimeWindow> {

        @Override
        public void process(Context ctx, Iterable<int[]> elements, Collector<String> out) {
            Map<Integer, Integer> counter = new HashMap<>();
            for (int[] e : elements) {
                counter.merge(e[0], e[1], Integer::sum);
            }

            // 按count降序排序，取Top-N
            List<Map.Entry<Integer, Integer>> sorted = new ArrayList<>(counter.entrySet());
            sorted.sort((a, b) -> b.getValue().compareTo(a.getValue()));

            StringBuilder sb = new StringBuilder();
            int i = 0;
            for (Map.Entry<Integer, Integer> entry : sorted) {
                if (i >= TOP_N) break;
                if (i > 0) sb.append(",");
                sb.append(entry.getKey()).append(":").append(entry.getValue());
                i++;
            }

            if (sb.length() > 0) {
                System.out.println("[RealTimeHot] Window end=" + new Date(ctx.window().getEnd())
                        + " items=" + sorted.size() + " topN=" + sb);
                out.collect(sb.toString());
            }
        }
    }

    /**
     * 写入Redis ZSet: ZADD realtime:hot count productId
     */
    public static class RedisHotSink
            extends org.apache.flink.streaming.api.functions.sink.RichSinkFunction<String> {
        private transient JedisPool jedisPool;

        @Override
        public void open(Configuration parameters) {
            JedisPoolConfig config = new JedisPoolConfig();
            config.setMaxTotal(10);
            config.setMaxIdle(5);
            jedisPool = new JedisPool(config,
                    env("REDIS_HOST", DEFAULT_REDIS_HOST),
                    envInt("REDIS_PORT", DEFAULT_REDIS_PORT),
                    envInt("REDIS_TIMEOUT", 5000));
        }

        @Override
        public void invoke(String value, Context ctx) {
            try (Jedis jedis = jedisPool.getResource()) {
                for (String item : value.split(",")) {
                    String[] kv = item.split(":");
                    int productId = Integer.parseInt(kv[0]);
                    int count = Integer.parseInt(kv[1]);
                    jedis.zincrby(REDIS_KEY_REALTIME_HOT, count, String.valueOf(productId));
                }
                jedis.zremrangeByRank(REDIS_KEY_REALTIME_HOT, 0, -21);
                System.out.println("[RealTimeHot] Redis updated, ZSet size="
                        + jedis.zcard(REDIS_KEY_REALTIME_HOT));
            } catch (Exception e) {
                System.err.println("[RealTimeHot] Error: " + e.getMessage());
            }
        }

        @Override
        public void close() {
            if (jedisPool != null) jedisPool.close();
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
