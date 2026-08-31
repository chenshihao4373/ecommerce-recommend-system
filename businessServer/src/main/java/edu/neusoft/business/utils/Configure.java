package edu.neusoft.business.utils;

import com.mongodb.MongoClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import redis.clients.jedis.Jedis;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Properties;

/**
 * Spring配置类
 *
 * 生成MongoDB和Redis的客户端Bean。
 * 配置参数从recommend.properties文件中读取。
 *
 * @author yuxiang
 */
@Configuration
public class Configure {

    private String mongoHost;
    private int mongoPort;
    private String redisHost;

    public Configure() {
        try {
            Properties properties = new Properties();
            Resource resource = new ClassPathResource("recommend.properties");
            properties.load(resource.getInputStream());
            this.mongoHost = properties.getProperty("mongo.host");
            this.mongoPort = Integer.parseInt(properties.getProperty("mongo.port"));
            this.redisHost = properties.getProperty("redis.host");
        } catch (FileNotFoundException e) {
            e.printStackTrace();
            System.exit(0);
        } catch (IOException e) {
            e.printStackTrace();
            System.exit(0);
        }
    }

    @Bean(name = "mongoClient")
    public MongoClient getMongoClient() {
        return new MongoClient(mongoHost, mongoPort);
    }

    @Bean(name = "jedis")
    public Jedis getRedisClient() {
        return new Jedis(redisHost, 6379);
    }
}
