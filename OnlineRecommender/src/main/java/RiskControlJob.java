import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.util.Properties;

/**
 * 风险控制作业
 * 检测同一用户1分钟内评分>=10次，标记为风险用户，写入Redis
 */
public class RiskControlJob {

    private static final String PRODUCT_RATING_PREFIX = "PRODUCT_RATING_PREFIX:";

    private static final String DEFAULT_KAFKA_BOOTSTRAP = "192.168.178.128:9092";
    private static final String DEFAULT_KAFKA_TOPIC = "log_bury_topic";
    private static final String DEFAULT_KAFKA_GROUP_ID = "risk-control-job";

    private static final String DEFAULT_REDIS_HOST = "192.168.178.128";
    private static final int DEFAULT_REDIS_PORT = 6379;
    private static final String REDIS_RISK_PREFIX = "risk:user:";

    private static final int RISK_THRESHOLD = 10;          // 1分钟内评分>=10次→风险
    private static final long WINDOW_MS = 60_000L;         // 1分钟窗口
    private static final long RISK_EXPIRE_SECONDS = 3600L; // 风险标记过期1小时

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(60_000L, CheckpointingMode.EXACTLY_ONCE);
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                env("CHECKPOINT_DIR", "file:///home/hadoop/flink-checkpoints/risk-control"));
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

        // 解析评分日志
        DataStream<RatingEvent> ratings = lines
                .flatMap((String line, Collector<RatingEvent> out) -> {
                    int idx = line.indexOf(PRODUCT_RATING_PREFIX);
                    if (idx < 0) return;
                    String data = line.substring(idx + PRODUCT_RATING_PREFIX.length()).trim();
                    String[] fields = data.split("\\|");
                    if (fields.length >= 4) {
                        try {
                            int userId = Integer.parseInt(fields[0].trim());
                            int productId = Integer.parseInt(fields[1].trim());
                            double score = Double.parseDouble(fields[2].trim());
                            long timestamp = Long.parseLong(fields[3].trim());
                            out.collect(new RatingEvent(userId, productId, score, timestamp));
                        } catch (NumberFormatException ignored) {}
                    }
                }).returns(RatingEvent.class).name("parse-rating");

        // 按用户分组，检测刷单行为
        ratings.keyBy(r -> r.userId)
                .process(new RiskDetector())
                .name("risk-detector")
                .addSink(new RedisRiskSink())
                .name("redis-risk-sink");

        env.execute("RiskControlJob");
    }

    /**
     * 风险检测器：使用状态+定时器，1分钟内>=10次→风险
     */
    public static class RiskDetector extends KeyedProcessFunction<Integer, RatingEvent, Integer> {

        // 状态: (count, firstEventTimestamp)
        private ValueState<Integer> countState;
        private ValueState<Long> firstEventTimeState;
        private ValueState<Boolean> timerSetState;

        @Override
        public void open(Configuration parameters) {
            countState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("count", Integer.class));
            firstEventTimeState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("firstEventTime", Long.class));
            timerSetState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("timerSet", Boolean.class));
        }

        @Override
        public void processElement(RatingEvent value, Context ctx, Collector<Integer> out) throws Exception {
            Integer count = countState.value();
            Long firstTime = firstEventTimeState.value();
            Boolean timerSet = timerSetState.value();

            long currentTime = ctx.timerService().currentProcessingTime();

            if (count == null || firstTime == null) {
                // 新窗口开始
                count = 0;
                firstTime = currentTime;
            }

            // 检查是否超过1分钟，重置窗口
            if (currentTime - firstTime > WINDOW_MS) {
                count = 0;
                firstTime = currentTime;
            }

            count++;
            countState.update(count);
            firstEventTimeState.update(firstTime);

            // 超过阈值，输出风险用户
            if (count >= RISK_THRESHOLD) {
                System.out.println("[RiskControl] ALERT! User " + value.userId
                        + " rated " + count + " times in 1 minute!");
                out.collect(value.userId);
                // 重置计数器，避免重复报警
                countState.update(0);
            }

            // 设置1分钟后的清理定时器
            if (timerSet == null || !timerSet) {
                ctx.timerService().registerProcessingTimeTimer(currentTime + WINDOW_MS + 1000);
                timerSetState.update(true);
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<Integer> out) throws Exception {
            // 定时器触发，清除状态
            countState.clear();
            firstEventTimeState.clear();
            timerSetState.clear();
        }
    }

    /**
     * 写入Redis: SET risk:user:{userId} "1" EX 3600
     */
    public static class RedisRiskSink extends org.apache.flink.streaming.api.functions.sink.RichSinkFunction<Integer> {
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
        public void invoke(Integer userId, Context context) {
            try (Jedis jedis = jedisPool.getResource()) {
                String key = REDIS_RISK_PREFIX + userId;
                jedis.setex(key, RISK_EXPIRE_SECONDS, "suspicious");
                System.out.println("[RiskControl] Flagged risk user: " + key);
            } catch (Exception e) {
                System.err.println("[RiskControl] Redis error: " + e.getMessage());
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
