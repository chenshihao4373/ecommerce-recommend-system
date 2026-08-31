import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/** 实时推荐结果 */
public class StreamRecs implements Serializable {
    private static final long serialVersionUID = 1L;

    public int userId;
    public List<ProductScore> recs;

    public StreamRecs() {}

    public StreamRecs(int userId, List<ProductScore> recs) {
        this.userId = userId;
        this.recs = new ArrayList<>(recs);
    }
}
