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
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.Properties;

/**
 * 数据质量监控
 * 每10秒统计评分日志的TPS和解析成功率，写入MySQL data_quality_metrics表
 * 表结构与RecommenderService查询对齐:
 *   metric_time, total_messages, parse_success, parse_fail
 */
public class DataQualityMonitor {

    private static final String PRODUCT_RATING_PREFIX = "PRODUCT_RATING_PREFIX:";

    private static final String DEFAULT_KAFKA_BOOTSTRAP = "192.168.178.128:9092";
    private static final String DEFAULT_KAFKA_TOPIC = "log_bury_topic";
    private static final String DEFAULT_KAFKA_GROUP_ID = "data-quality-monitor-v2";

    private static final String DEFAULT_MYSQL_URL =
            "jdbc:mysql://192.168.178.128:3306/spark"
                    + "?useSSL=false&serverTimezone=UTC&characterEncoding=utf8"
                    + "&allowPublicKeyRetrieval=true";
    private static final String DEFAULT_MYSQL_USER = "root";
    private static final String DEFAULT_MYSQL_PASSWORD = "CHANGE_ME";

    private static final String DEFAULT_REDIS_HOST = "192.168.178.128";
    private static final int DEFAULT_REDIS_PORT = 6379;

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(60_000L, CheckpointingMode.EXACTLY_ONCE);
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                env("CHECKPOINT_DIR", "file:///home/hadoop/flink-checkpoints/data-quality"));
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

        // 每10秒统计一次: total_messages(总日志行数), parse_success(成功解析的评分), parse_fail(解析失败)
        lines.windowAll(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .process(new QualityWindowFunction())
                .name("quality-10s")
                .addSink(new MySQLQualitySink())
                .name("mysql-quality-sink");

        // 断流检测
        lines.filter(line -> line != null && line.contains(PRODUCT_RATING_PREFIX))
                .map(line -> 1L).returns(Long.class)
                .keyBy(r -> "global")
                .process(new StalenessDetector(30_000L))
                .name("staleness-detector");

        env.execute("DataQualityMonitor");
    }

    // ==================== 质量窗口 ====================
    public static class QualityWindowFunction
            extends ProcessAllWindowFunction<String, int[], TimeWindow> {
        @Override
        public void process(Context ctx, Iterable<String> elements, Collector<int[]> out) {
            int totalMessages = 0;
            int parseSuccess = 0;
            int parseFail = 0;
            for (String line : elements) {
                totalMessages++;
                if (line.contains(PRODUCT_RATING_PREFIX)) {
                    String data = line.substring(line.indexOf(PRODUCT_RATING_PREFIX)
                            + PRODUCT_RATING_PREFIX.length()).trim();
                    if (data.split("\\|").length >= 4) parseSuccess++;
                    else parseFail++;
                }
            }
            System.out.println("[DataQuality] total=" + totalMessages
                    + " success=" + parseSuccess + " fail=" + parseFail);
            out.collect(new int[]{totalMessages, parseSuccess, parseFail});
        }
    }

    // ==================== 断流检测 ====================
    public static class StalenessDetector extends KeyedProcessFunction<String, Long, String> {
        private final long maxIdleMs;
        private ValueState<Long> lastEventTime;

        public StalenessDetector(long maxIdleMs) { this.maxIdleMs = maxIdleMs; }

        @Override
        public void open(Configuration parameters) {
            lastEventTime = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("lastEventTime", Long.class));
        }

        @Override
        public void processElement(Long value, Context ctx, Collector<String> out) throws Exception {
            long now = ctx.timerService().currentProcessingTime();
            lastEventTime.update(now);
            ctx.timerService().registerProcessingTimeTimer(now + maxIdleMs);
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
            Long last = lastEventTime.value();
            if (last != null && timestamp - last >= maxIdleMs) {
                String alert = "STALE: " + ((timestamp - last) / 1000) + "s no data";
                System.err.println("[DataQuality] " + alert);
                try (JedisPool pool = new JedisPool(DEFAULT_REDIS_HOST, DEFAULT_REDIS_PORT);
                     Jedis jedis = pool.getResource()) {
                    jedis.setex("alert:data-quality", 120, alert);
                }
                out.collect(alert);
            }
        }
    }

    // ==================== MySQL Sink (匹配RecommenderService查询) ====================
    public static class MySQLQualitySink
            extends org.apache.flink.streaming.api.functions.sink.RichSinkFunction<int[]> {
        private transient Connection conn;
        private transient PreparedStatement stmt;

        @Override
        public void open(Configuration parameters) throws Exception {
            conn = DriverManager.getConnection(
                    env("MYSQL_URL", DEFAULT_MYSQL_URL),
                    env("MYSQL_USER", DEFAULT_MYSQL_USER),
                    env("MYSQL_PASSWORD", DEFAULT_MYSQL_PASSWORD));
            try (Statement s = conn.createStatement()) {
                s.execute("CREATE TABLE IF NOT EXISTS data_quality_metrics ("
                        + "id INT AUTO_INCREMENT PRIMARY KEY,"
                        + "metric_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
                        + "total_messages INT NOT NULL DEFAULT 0,"
                        + "parse_success INT NOT NULL DEFAULT 0,"
                        + "parse_fail INT NOT NULL DEFAULT 0"
                        + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
            }
            stmt = conn.prepareStatement(
                    "INSERT INTO data_quality_metrics(total_messages, parse_success, parse_fail)"
                            + " VALUES(?, ?, ?)");
        }

        @Override
        public void invoke(int[] quality, Context context) throws Exception {
            ensureConnected();
            stmt.setInt(1, quality[0]);  // total_messages
            stmt.setInt(2, quality[1]);  // parse_success
            stmt.setInt(3, quality[2]);  // parse_fail
            stmt.executeUpdate();
        }

        @Override
        public void close() throws Exception {
            if (stmt != null) stmt.close();
            if (conn != null) conn.close();
        }

        private void ensureConnected() throws Exception {
            if (conn == null || conn.isClosed()) {
                conn = DriverManager.getConnection(
                        env("MYSQL_URL", DEFAULT_MYSQL_URL),
                        env("MYSQL_USER", DEFAULT_MYSQL_USER),
                        env("MYSQL_PASSWORD", DEFAULT_MYSQL_PASSWORD));
            }
        }
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return (value == null || value.trim().isEmpty()) ? defaultValue : value.trim();
    }
}
