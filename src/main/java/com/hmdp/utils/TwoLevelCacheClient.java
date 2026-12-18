package com.hmdp.utils;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static com.hmdp.utils.RedisConstants.*;

/**
 * 二级缓存客户端：
 * 一级缓存 Caffeine（进程内，纳秒级读取，容量受限 + 短 TTL），
 * 二级缓存 Redis（跨实例共享，长 TTL），
 * 写操作通过 Redis 发布订阅广播失效，保证多实例本地缓存最终一致。
 */
@Slf4j
@Component
public class TwoLevelCacheClient implements MessageListener {

    private final StringRedisTemplate stringRedisTemplate;
    private final RedissonClient redissonClient;

    /**
     * 一级缓存：key -> JSON 字符串，空串表示数据库中的空值（防缓存穿透）
     */
    private final Cache<String, String> localCache = Caffeine.newBuilder()
            .maximumSize(CACHE_LOCAL_MAX_SIZE)
            .expireAfterWrite(CACHE_LOCAL_TTL, TimeUnit.MINUTES)
            .build();

    public TwoLevelCacheClient(StringRedisTemplate stringRedisTemplate, RedissonClient redissonClient) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.redissonClient = redissonClient;
    }

    /**
     * 先查一级缓存，再查二级缓存，都未命中时加分布式锁回源数据库并重建缓存
     */
    public <R, ID> R queryWithPassThrough(String keyPrefix, ID id, Class<R> type,
                                          Function<ID, R> dbFallback, Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        // 1.先查一级缓存（本地）
        String localJson = localCache.getIfPresent(key);
        if (localJson != null) {
            return parse(localJson, type);
        }
        // 2.一级缓存未命中，查二级缓存（Redis）
        String redisJson = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isNotBlank(redisJson)) {
            // 回填一级缓存后返回
            localCache.put(key, redisJson);
            return JSONUtil.toBean(redisJson, type);
        }
        // 命中的是空值，说明数据库也不存在，直接返回（防穿透）
        if (redisJson != null) {
            localCache.put(key, "");
            return null;
        }
        // 3.两级缓存都未命中，加分布式锁重建缓存（防击穿）
        RLock lock = redissonClient.getLock(LOCK_CACHE_KEY + key);
        boolean isLock = false;
        try {
            isLock = lock.tryLock(3, 10, TimeUnit.SECONDS);
            if (!isLock) {
                // 获取锁失败，休眠后重试，等待持锁线程重建缓存
                Thread.sleep(50);
                return queryWithPassThrough(keyPrefix, id, type, dbFallback, time, unit);
            }
            // 双重检查：可能其它线程已经重建完成
            String recheckJson = stringRedisTemplate.opsForValue().get(key);
            if (recheckJson != null) {
                localCache.put(key, recheckJson);
                return parse(recheckJson, type);
            }
            // 4.查询数据库
            R r = dbFallback.apply(id);
            if (r == null) {
                // 数据库不存在，写入空值缓存，防止缓存穿透
                stringRedisTemplate.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
                localCache.put(key, "");
                return null;
            }
            // 5.依次写入二级缓存和一级缓存
            String json = JSONUtil.toJsonStr(r);
            stringRedisTemplate.opsForValue().set(key, json, time, unit);
            localCache.put(key, json);
            return r;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } finally {
            // 6.释放锁
            if (isLock && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    /**
     * 删除缓存：本地立即清理，Redis 删除，并广播通知其它实例清理各自的本地缓存
     */
    public void evict(String key) {
        localCache.invalidate(key);
        stringRedisTemplate.delete(key);
        stringRedisTemplate.convertAndSend(CACHE_INVALIDATE_TOPIC, key);
    }

    /**
     * 订阅缓存失效广播，清理本实例的一级缓存
     */
    @Override
    public void onMessage(Message message, byte[] pattern) {
        String key = new String(message.getBody(), StandardCharsets.UTF_8);
        localCache.invalidate(key);
        log.debug("收到缓存失效广播，已清理本地缓存：{}", key);
    }

    private <R> R parse(String json, Class<R> type) {
        if (StrUtil.isBlank(json)) {
            return null;
        }
        return JSONUtil.toBean(json, type);
    }
}
