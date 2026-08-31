package edu.neusoft.business.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoClient;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.util.JSON;
import edu.neusoft.business.model.domain.Rating;
import edu.neusoft.business.model.request.ProductRatingRequest;
import edu.neusoft.business.utils.Constant;
import org.bson.Document;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import redis.clients.jedis.Jedis;

import java.io.IOException;

/**
 * 评分服务
 *
 * 处理用户对商品的评分操作，包括：
 *   1. 写入MongoDB持久化
 *   2. 写入Redis用户最近评分队列（用于实时推荐）
 *   3. 埋点日志输出（供Flume采集后进入Kafka，触发Flink实时推荐）
 *
 * @author yuxiang
 */
@Service
public class RatingService {

    @Autowired
    private MongoClient mongoClient;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private Jedis jedis;

    private MongoCollection<Document> ratingCollection;

    private MongoCollection<Document> getRatingCollection() {
        if (null == ratingCollection)
            ratingCollection = mongoClient.getDatabase(Constant.MONGODB_DATABASE)
                    .getCollection(Constant.MONGODB_RATING_COLLECTION);
        return ratingCollection;
    }

    private Rating documentToRating(Document document) {
        try {
            return objectMapper.readValue(JSON.serialize(document), Rating.class);
        } catch (IOException e) {
            e.printStackTrace();
            return null;
        }
    }

    /**
     * 处理商品评分
     * 1. 更新Redis用户最近评分队列
     * 2. 写入MongoDB（更新或新增）
     */
    public boolean productRating(ProductRatingRequest request) {
        Rating rating = new Rating(request.getUserId(), request.getProductId(), request.getScore());
        updateRedis(rating);
        if (ratingExist(rating.getUserId(), rating.getUserId())) {
            return updateRating(rating);
        } else {
            return newRating(rating);
        }
    }

    /**
     * 更新Redis用户评分队列
     * 保留最近REDIS_PRODUCT_RATING_QUEUE_SIZE条
     */
    private void updateRedis(Rating rating) {
        String redisKey = "userId:" + rating.getUserId();
        String redisValue = rating.getProductId() + ":" + rating.getScore();

        if (jedis.exists(redisKey) &&
                jedis.llen(redisKey) >= Constant.REDIS_PRODUCT_RATING_QUEUE_SIZE) {
            jedis.rpop(redisKey);
        }
        jedis.lpush(redisKey, redisValue);
    }

    private boolean newRating(Rating rating) {
        try {
            getRatingCollection().insertOne(
                    Document.parse(objectMapper.writeValueAsString(rating)));
            return true;
        } catch (JsonProcessingException e) {
            e.printStackTrace();
            return false;
        }
    }

    private boolean ratingExist(int userId, int productId) {
        return null != findRating(userId, productId);
    }

    private boolean updateRating(Rating rating) {
        BasicDBObject basicDBObject = new BasicDBObject();
        basicDBObject.append("userId", rating.getUserId());
        basicDBObject.append("productId", rating.getProductId());
        getRatingCollection().updateOne(basicDBObject,
                new Document().append("$set", new Document("score", rating.getScore())));
        return true;
    }

    private Rating findRating(int userId, int productId) {
        BasicDBObject basicDBObject = new BasicDBObject();
        basicDBObject.append("userId", userId);
        basicDBObject.append("productId", productId);
        FindIterable<Document> documents = getRatingCollection().find(basicDBObject);
        if (documents.first() == null)
            return null;
        return documentToRating(documents.first());
    }
}
