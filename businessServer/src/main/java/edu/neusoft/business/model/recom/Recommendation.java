package edu.neusoft.business.model.recom;

/**
 * 推荐结果实体
 *
 * @author yuxiang
 */
public class Recommendation {

    private int productId;
    private double score;

    public Recommendation() {}

    public Recommendation(int productId, double score) {
        this.productId = productId;
        this.score = score;
    }

    public int getProductId() { return productId; }
    public void setProductId(int productId) { this.productId = productId; }
    public double getScore() { return score; }
    public void setScore(double score) { this.score = score; }
}
