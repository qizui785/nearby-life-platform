package com.hmdp.utils;

public class RedisConstants {
    public static final String LOGIN_CODE_KEY = "login:code:";
    public static final Long LOGIN_CODE_TTL = 2L;
    public static final String LOGIN_USER_KEY = "login:token:";
    public static final Long LOGIN_USER_TTL = 36000L;

    public static final Long CACHE_NULL_TTL = 2L;

    public static final Long CACHE_SHOP_TTL = 30L;
    public static final String CACHE_SHOP_KEY = "cache:shop:";

    // 布隆过滤器：商铺 id 集合，用于拦截无效查询（缓存穿透）
    public static final String BLOOM_SHOP_KEY = "bloom:shop:";
    // 预估要写入的商铺数量
    public static final Long BLOOM_SHOP_EXPECTED_INSERTIONS = 10000L;
    // 允许的误判率
    public static final Double BLOOM_SHOP_FALSE_PROBABILITY = 0.01;

    // 二级缓存：本地 Caffeine 配置，
    public static final Long CACHE_LOCAL_TTL = 5L;
    public static final Long CACHE_LOCAL_MAX_SIZE = 10000L;
    // 缓存失效广播频道，多实例间同步清理本地缓存
    public static final String CACHE_INVALIDATE_TOPIC = "cache:invalidate";
    // 缓存重建用的分布式锁前缀
    public static final String LOCK_CACHE_KEY = "lock:cache:";

    public static final String LOCK_SHOP_KEY = "lock:shop:";
    public static final Long LOCK_SHOP_TTL = 10L;

    public static final String SECKILL_STOCK_KEY = "seckill:stock:";
    public static final String BLOG_LIKED_KEY = "blog:liked:";
    public static final String FEED_KEY = "feed:";
    public static final String SHOP_GEO_KEY = "shop:geo:";
    public static final String USER_SIGN_KEY = "sign:";
}
