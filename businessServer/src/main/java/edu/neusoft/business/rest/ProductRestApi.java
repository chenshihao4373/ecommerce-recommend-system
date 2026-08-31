package edu.neusoft.business.rest;

import ch.qos.logback.classic.spi.EventArgUtil;
import edu.neusoft.business.model.domain.Product;
import edu.neusoft.business.model.domain.User;
import edu.neusoft.business.model.recom.Recommendation;
import edu.neusoft.business.model.request.*;
import edu.neusoft.business.service.ProductService;
import edu.neusoft.business.service.RatingService;
import edu.neusoft.business.service.RecommenderService;
import edu.neusoft.business.service.UserService;
import edu.neusoft.business.utils.Constant;
import org.apache.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.*;

import java.util.*;

/**
 * 商品相关REST API
 *
 * @author yuxiang
 */
@RequestMapping("/rest/product")
@RestController
public class ProductRestApi {

    private static Logger logger = Logger.getLogger(ProductRestApi.class.getName());

    @Autowired
    private RecommenderService recommenderService;
    @Autowired
    private ProductService productService;
    @Autowired
    private UserService userService;
    @Autowired
    private RatingService ratingService;

    private Map<String, Object> ok(Map<String, Object> data) {
        data.put("success", true);
        return data;
    }

    @RequestMapping(value = "/hot", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getHotProducts(@RequestParam("num") int num) {
        List<Recommendation> recommendations = recommenderService.getHotRecommendations(new HotRecommendationRequest(num));
        return ok(new HashMap<String, Object>() {{ put("products", productService.getRecommendProducts(recommendations)); }});
    }

    @RequestMapping(value = "/rate", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getRateMoreProducts(@RequestParam("num") int num) {
        List<Recommendation> recommendations = recommenderService.getRateMoreRecommendations(new RateMoreRecommendationRequest(num));
        List<Product> recommendProducts = productService.getRecommendProducts(recommendations);
        for (Product recommendProduct : recommendProducts) {
            System.out.println(recommendProduct.getProductId());
        }
        return ok(new HashMap<String, Object>() {{ put("products",recommendProducts);}});
    }

    @RequestMapping(value = "/itemcf/{id}", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getItemCFProducts(@PathVariable("id") int id) {
        List<Recommendation> recommendations = recommenderService.getItemCFRecommendations(new ItemCFRecommendationRequest(id));
        Map<String, Object> result = new HashMap<>();
        result.put("productId", id);
        result.put("recs", recommendations);
        result.put("products", productService.getRecommendProducts(recommendations));
        return ok(result);
    }

    @RequestMapping(value = "/contentbased/{id}", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getContentBasedProducts(@PathVariable("id") int id) {
        List<Recommendation> recommendations = recommenderService.getContentBasedRecommendations(new ContentBasedRecommendationRequest(id));
        Map<String, Object> result = new HashMap<>();
        result.put("productId", id);
        result.put("recs", recommendations);
        result.put("products", productService.getRecommendProducts(recommendations));
        return ok(result);
    }

    @RequestMapping(value = "/info/{id}", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getProductInfo(@PathVariable("id") int id) {
        return ok(new HashMap<String, Object>() {{ put("product", productService.findByProductId(id)); }});
    }

    @RequestMapping(value = "/search", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getSearchProducts(@RequestParam("query") String query) {
        try {
            query = new String(query.getBytes("ISO-8859-1"), "UTF-8");
        } catch (java.io.UnsupportedEncodingException e) {
            e.printStackTrace();
        }
        List<Product> products = productService.findByProductName(query);
        return ok(new HashMap<String, Object>() {{ put("products", products); }});
    }

    @RequestMapping(value = "/rate/{id}", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> rateToProduct(@PathVariable("id") int id,
                                             @RequestParam("score") Double score,
                                             @RequestParam("username") String username) {
        User user = userService.findByUsername(username);
        ProductRatingRequest request = new ProductRatingRequest(user.getUserId(), id, score);
        boolean complete = ratingService.productRating(request);

        if (complete) {
            System.out.println("=========Rating Log=========");
            logger.info(Constant.PRODUCT_RATING_PREFIX + ":" +
                    user.getUserId() + "|" + id + "|" + request.getScore() + "|" +
                    System.currentTimeMillis() / 1000);
        }
        return ok(new HashMap<String, Object>() {{ put("message", "Rating completed successfully."); }});
    }

    @RequestMapping(value = "/rate-by-userid/{id}", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> rateByUserId(@PathVariable("id") int id,
                                             @RequestParam("score") Double score,
                                             @RequestParam("userId") int userId) {
        ProductRatingRequest request = new ProductRatingRequest(userId, id, score);
        boolean complete = ratingService.productRating(request);
        if (complete) {
            System.out.println("=========Rating Log=========");
            logger.info(Constant.PRODUCT_RATING_PREFIX + ":" +
                    userId + "|" + id + "|" + score + "|" +
                    System.currentTimeMillis() / 1000);
        }
        return ok(new HashMap<String, Object>() {{ put("message", "Rating completed successfully."); }});
    }

    @RequestMapping(value = "/offline", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getOfflineProducts(@RequestParam("username") String username,
                                                  @RequestParam("num") int num) {
        User user = userService.findByUsername(username);
        List<Recommendation> recommendations = recommenderService.getCollaborativeFilteringRecommendations(
                new UserRecommendationRequest(user.getUserId(), num));
        return ok(new HashMap<String, Object>() {{ put("products", productService.getRecommendProducts(recommendations)); put("recs", recommendations); }});
    }

    @RequestMapping(value = "/offline-by-userid", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getOfflineProductsByUserId(@RequestParam("userId") int userId,
                                                          @RequestParam("num") int num) {
        List<Recommendation> recommendations = recommenderService.getCollaborativeFilteringRecommendations(
                new UserRecommendationRequest(userId, num));
        return ok(new HashMap<String, Object>() {{ put("products", productService.getRecommendProducts(recommendations)); put("recs", recommendations); }});
    }

    @RequestMapping(value = "/stream", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getStreamProducts(@RequestParam("username") String username,
                                                 @RequestParam("num") int num) {
        String uname = (username == null || username.isEmpty()) ? "test" : username;
        User user = userService.findByUsername(uname);
        List<Recommendation> recommendations = recommenderService.getStreamRecommendations(
                new UserRecommendationRequest(user.getUserId(), num));
        return ok(new HashMap<String, Object>() {{ put("products", productService.getRecommendProducts(recommendations)); put("recs", recommendations); }});
    }

    @RequestMapping(value = "/stream-by-userid", produces = "application/json", method = RequestMethod.GET)
    public Map<String, Object> getStreamByUserId(@RequestParam("userId") int userId,
                                                  @RequestParam("num") int num) {
        List<Recommendation> recommendations = recommenderService.getStreamRecommendations(
                new UserRecommendationRequest(userId, num));
        return ok(new HashMap<String, Object>() {{ put("products", productService.getRecommendProducts(recommendations)); put("recs", recommendations); }});
    }

    // ===== 以下为新API端点 =====
    @RequestMapping(value = "/realtime-hot", produces = "application/json", method = RequestMethod.GET)
    public String getRealTimeHot(@RequestParam(value = "num", defaultValue = "10") int num) {
        return new com.google.gson.Gson().toJson(recommenderService.getRealTimeHotProducts(num));
    }

    @RequestMapping(value = "/quality-metrics", produces = "application/json", method = RequestMethod.GET)
    public String getQualityMetrics(@RequestParam(value = "limit", defaultValue = "60") int limit) {
        return new com.google.gson.Gson().toJson(recommenderService.getQualityMetrics(limit));
    }

    @RequestMapping(value = "/risk-status", produces = "application/json", method = RequestMethod.GET)
    public String getRiskStatus() {
        return new com.google.gson.Gson().toJson(recommenderService.getRiskStatus());
    }

    @RequestMapping(value = "/profile", produces = "application/json", method = RequestMethod.GET)
    public String getUserProfile(@RequestParam(value = "userId", defaultValue = "1") int userId) {
        return new com.google.gson.Gson().toJson(recommenderService.getUserProfile(userId));
    }
}
