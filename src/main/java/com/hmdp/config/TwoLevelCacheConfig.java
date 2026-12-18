package com.hmdp.config;

import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.TwoLevelCacheClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

/**
 * 二级缓存相关配置：注册订阅容器，监听缓存失效广播频道
 */
@Configuration
public class TwoLevelCacheConfig {

    @Bean
    public RedisMessageListenerContainer cacheInvalidateListenerContainer(
            RedisConnectionFactory connectionFactory, TwoLevelCacheClient twoLevelCacheClient) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener(twoLevelCacheClient, new ChannelTopic(RedisConstants.CACHE_INVALIDATE_TOPIC));
        return container;
    }
}
