package com.hmdp.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    /**
     * 秒杀订单交换机
     */
    public static final String SECKILL_EXCHANGE = "seckill.exchange";
    /**
     * 秒杀订单队列
     */
    public static final String ORDER_QUEUE = "seckill.order.queue";
    /**
     * 秒杀订单路由key
     */
    public static final String ORDER_ROUTING_KEY = "seckill.order";
    /**
     * 延迟重试队列：消息在队列中停留10秒后经默认交换机回到业务队列
     */
    public static final String RETRY_QUEUE = "seckill.order.retry.queue";
    /**
     * 死信队列：重试3次仍失败的消息进入这里，人工/补偿处理
     */
    public static final String DLQ = "seckill.order.dlq";

    /**
     * 重试间隔（毫秒）
     */
    public static final int RETRY_TTL = 10000;
    /**
     * 最大重试次数
     */
    public static final int MAX_RETRY = 3;
    /**
     * 消息头：已重试次数
     */
    public static final String RETRY_HEADER = "x-retry-count";
    /**
     * 秒杀订单交换机
     */
    // 交换机：直接交换机，根据路由key将消息路由到指定队列，没有路由key的会丢弃
    // 交换机：fanout交换机，将消息广播到所有绑定的队列
    // 交换机：headers交换机，根据消息头进行路由
    // 交换机：topic交换机，根据路由key的前缀匹配路由
    @Bean
    public DirectExchange seckillExchange() {
        return new DirectExchange(SECKILL_EXCHANGE, true, false);
    }
    /**
     * 秒杀订单队列
     */
    // 队列：持久化队列，消息会持久化到磁盘，重启后不会丢失
    // 队列：非持久化队列，消息会暂存在内存中，重启后会丢失
    // 队列：临时队列，消息会暂存在内存中，重启后会丢失
    // 队列：临时队列，消息会暂存在内存中，重启后会丢失
    @Bean
    public Queue seckillOrderQueue() {
        return QueueBuilder.durable(ORDER_QUEUE).build();
    }
    /**
     * 秒杀订单绑定
     */
    // 绑定：将队列绑定到交换机，指定路由key
    // 绑定：将队列绑定到交换机，指定路由key的前缀
    // 绑定：将队列绑定到交换机，指定路由key的后缀
    // 绑定：将队列绑定到交换机，指定路由key的正则表达式
    // 绑定：将队列绑定到交换机，指定路由key的正则表达式
    @Bean
    public Binding seckillOrderBinding() {
        return BindingBuilder.bind(seckillOrderQueue()).to(seckillExchange()).with(ORDER_ROUTING_KEY);
    }

    /**
     * 秒杀订单延迟重试队列
     */
    // 队列：持久化队列，消息会持久化到磁盘，重启后不会丢失
    // 队列：非持久化队列，消息会暂存在内存中，重启后会丢失
    // 队列：临时队列，消息会暂存在内存中，重启后会丢失
    // 队列：临时队列，消息会暂存在内存中，重启后会丢失
    @Bean
    public Queue seckillOrderRetryQueue() {
        return QueueBuilder.durable(RETRY_QUEUE)
                .ttl(RETRY_TTL)
                // 过期后通过默认交换机回到业务队列
                .deadLetterExchange("")
                .deadLetterRoutingKey(ORDER_QUEUE)
                .build();
    }
    /**
     * 秒杀订单死信队列
     */
    // 队列：持久化队列，消息会持久化到磁盘，重启后不会丢失
    // 队列：非持久化队列，消息会暂存在内存中，重启后会丢失
    // 队列：临时队列，消息会暂存在内存中，重启后会丢失
    // 队列：临时队列，消息会暂存在内存中，重启后会丢失
    @Bean
    public Queue seckillOrderDlq() {
        return QueueBuilder.durable(DLQ).build();
    }

    /**
     * 消息体使用JSON序列化，避免Java原生序列化的兼容性问题
     */
    // 消息转换器：将Java对象转换为JSON字符串，再发送到队列
    // 消息转换器：将JSON字符串转换为Java对象，再从队列中取出
    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }
}
