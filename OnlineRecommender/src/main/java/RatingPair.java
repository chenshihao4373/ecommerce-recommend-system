import java.io.Serializable;

/** 用户近期评分对 */
public class RatingPair implements Serializable {
    private static final long serialVersionUID = 1L;

    public int productId;
    public double score;

    public RatingPair() {}

    public RatingPair(int productId, double score) {
        this.productId = productId;
        this.score = score;
    }
}
