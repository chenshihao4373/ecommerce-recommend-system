# 电商推荐系统（E-commerce Recommend System）

面向电商平台的大数据智能推荐系统，采用 **Lambda 架构**（离线批处理 + 实时流处理），覆盖从数据加载、离线训练、实时计算到业务接口推送的完整链路。

> 🖥️ **在线演示**：https://chenshihao4373.github.io/ecommerce-recommend-system/（前端模拟版：给商品打分 → 推荐实时重排，交互效果与真实系统一致；真实引擎为 Spark MLlib ALS 离线训练 + Flink 实时重算）

## 项目作用
用户浏览/评分 → 离线模型训练 + 实时行为分析 → 生成「猜你喜欢」「相似推荐」「热门榜单」等个性化推荐结果。

## 技术栈
- **Spark MLlib ALS** 离线协同过滤：rank=9, lambda=0.06, iter=15
- **ItemCF（物品协同过滤）+ TF-IDF 内容推荐** 作为离线召回补充
- **Flink + Kafka** 实时推荐：AsyncDataStream 异步 IO、广播变量、Checkpoint 精确一次（Exactly-Once）
- **Redis** 结果缓存 · **MongoDB** 评分/商品存储 · **MySQL** 业务数据
- **Spring Boot + WebSocket** 业务接口层与实时推送

## 模块结构
| 模块 | 说明 |
|---|---|
| `DataLoader` | 读取原始评分数据，清洗后写入 MongoDB |
| `offlineRecommend` | ALS 离线训练 + 离线召回（协同过滤 / 热门 / 内容） |
| `ItemCFRecommend` | ItemCF 物品协同过滤 + 内容推荐召回 |
| `OnlineRecommender` | Flink 实时处理用户行为，输出实时热门 / 实时推荐 |
| `businessServer` | Spring Boot 业务接口 + WebSocket 实时推送前端 |

## 运行方式
1. 本地准备 MongoDB / Redis / MySQL / Kafka 环境，按各模块 `pom.xml` 依次构建（`mvn package`）
2. 执行顺序：`DataLoader` → `offlineRecommend` → `ItemCFRecommend` → `OnlineRecommender` → `businessServer`
3. 连接信息位于各模块配置文件中（**密码已打码为 `CHANGE_ME`，请替换为你本地的真实值**）
4. 原始评分数据（`*.csv`）体积较大未入库，可按 `DataLoader` 中定义的数据结构自行准备
