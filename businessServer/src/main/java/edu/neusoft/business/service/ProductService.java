package edu.neusoft.business.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.MongoClient;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.util.JSON;
import edu.neusoft.business.model.domain.Product;
import edu.neusoft.business.model.recom.Recommendation;
import edu.neusoft.business.utils.Constant;
import org.bson.Document;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * 商品服务
 *
 * 提供商品信息的查询、搜索功能，
 * 并附上商品的平均评分。
 *
 * @author yuxiang
 */
@Service
public class ProductService {

    @Autowired
    private MongoClient mongoClient;
    @Autowired
    private ObjectMapper objectMapper;

    private MongoCollection<Document> productCollection;
    private MongoCollection<Document> averageProductsScoreCollection;

    private MongoCollection<Document> getProductCollection() {
        if (null == productCollection)
            productCollection = mongoClient.getDatabase(Constant.MONGODB_DATABASE)
                    .getCollection(Constant.MONGODB_PRODUCT_COLLECTION);
        return productCollection;
    }

    private MongoCollection<Document> getAverageProductsScoreCollection() {
        if (null == averageProductsScoreCollection)
            averageProductsScoreCollection = mongoClient.getDatabase(Constant.MONGODB_DATABASE)
                    .getCollection(Constant.MONGODB_AVERAGE_PRODUCTS_SCORE_COLLECTION);
        return averageProductsScoreCollection;
    }

    public List<Product> getRecommendProducts(List<Recommendation> recommendations) {
        List<Integer> ids = new ArrayList<>();
        for (Recommendation rec : recommendations) {
            ids.add(rec.getProductId());
        }
        for (Integer id : ids) {
            System.out.println(id);
        }
        return getProducts(ids);
    }

    private List<Product> getProducts(List<Integer> productIds) {
        FindIterable<Document> documents = getProductCollection()
                .find(Filters.in("productId", productIds));
        List<Product> products = new ArrayList<>();
        for (Document document : documents) {
            products.add(documentToProduct(document));
        }
        return products;
    }

    private Product documentToProduct(Document document) {
        try {
            Product product = objectMapper.readValue(JSON.serialize(document), Product.class);
            Document score = getAverageProductsScoreCollection()
                    .find(Filters.eq("productId", product.getProductId())).first();
            if (null == score || score.isEmpty())
                product.setScore(0D);
            else
                product.setScore((Double) score.get("avg", 0D));
            return product;
        } catch (IOException e) {
            e.printStackTrace();
            return null;
        }
    }

    public Product findByProductId(int productId) {
        Document document = getProductCollection()
                .find(new Document("productId", productId)).first();
        if (document == null || document.isEmpty())
            return null;
        return documentToProduct(document);
    }

    public List<Product> findByProductName(String name) {
        FindIterable<Document> documents = getProductCollection()
                .find(Filters.regex("name", name));
        List<Product> products = new ArrayList<>();
        for (Document document : documents) {
            products.add(documentToProduct(document));
        }
        return products;
    }
}
