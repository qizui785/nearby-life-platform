package com.hmdp.utils;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.util.List;

import static com.hmdp.utils.RedisConstants.*;

/**
 * 商铺布隆过滤器：
 * 应用启动时把数据库中所有商铺 id 载入过滤器，查询前先做前置校验，
 * 过滤器判定 id 不存在则直接返回，避免无效请求穿透到 Redis 和数据库。
 */
@Slf4j
@Component
public class ShopBloomFilter {

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private ShopMapper shopMapper;

    private RBloomFilter<Long> bloomFilter;

    @PostConstruct
    public void init() {
        bloomFilter = redissonClient.getBloomFilter(BLOOM_SHOP_KEY);
        // tryInit 仅在 Redis 中不存在该过滤器时初始化并返回 true，
        // 此时才需要把数据库中的商铺 id 全量预热进去，避免每次重启重复写入
        if (bloomFilter.tryInit(BLOOM_SHOP_EXPECTED_INSERTIONS, BLOOM_SHOP_FALSE_PROBABILITY)) {
            long count = loadAllShopIds();
            log.info("商铺布隆过滤器初始化完成，已载入 {} 个商铺 id", count);
        }
    }

    private long loadAllShopIds() {
        List<Object> ids = shopMapper.selectObjs(new QueryWrapper<Shop>().select("id"));
        for (Object id : ids) {
            bloomFilter.add(((Number) id).longValue());
        }
        return ids.size();
    }

    /**
     * 判断商铺 id 是否可能存在：
     * 返回 false 表示一定不存在（可以放心拦截），返回 true 表示可能存在（需要继续查询）
     */
    public boolean mightContain(Long id) {
        return id != null && bloomFilter.contains(id);
    }

    /**
     * 新增商铺后写入过滤器，避免合法 id 被误拦
     */
    public void add(Long id) {
        if (id != null) {
            bloomFilter.add(id);
        }
    }
}
