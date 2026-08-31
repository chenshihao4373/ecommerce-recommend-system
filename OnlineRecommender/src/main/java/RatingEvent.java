import java.io.Serializable;

/** 解析后的评分事件 */
public class RatingEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    public int userId;
    public int productId;
    public double score;
    public long timestamp;

    public RatingEvent() {}

    public RatingEvent(int userId, int productId, double score, long timestamp) {
        this.userId = userId;
        this.productId = productId;
        this.score = score;
        this.timestamp = timestamp;
    }
}
