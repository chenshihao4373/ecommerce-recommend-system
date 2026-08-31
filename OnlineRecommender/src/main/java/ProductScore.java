import java.io.Serializable;

/** 推荐商品及得分 */
public class ProductScore implements Serializable {
    private static final long serialVersionUID = 1L;

    public int productId;
    public double score;

    public ProductScore() {}

    public ProductScore(int productId, double score) {
        this.productId = productId;
        this.score = score;
    }
}
