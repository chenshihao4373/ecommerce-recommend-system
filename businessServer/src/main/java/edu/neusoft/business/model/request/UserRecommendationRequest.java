package edu.neusoft.business.model.request;

public class UserRecommendationRequest {
    private int userId;
    private int num;
    public UserRecommendationRequest() {}
    public UserRecommendationRequest(int userId, int num) { this.userId = userId; this.num = num; }
    public int getUserId() { return userId; }
    public void setUserId(int userId) { this.userId = userId; }
    public int getNum() { return num; }
    public void setNum(int num) { this.num = num; }
}
