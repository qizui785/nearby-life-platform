package com.hmdp.mq;

import com.hmdp.config.RabbitMQConfig;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.io.IOException;
import java.util.Map;

/**
 * 秒杀订单消费者：手动ACK + 失败重试 + 死信兜底
 */
@Component
public class SeckillOrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(SeckillOrderConsumer.class);

    @Resource
    private IVoucherOrderService voucherOrderService;
    @Resource
    private RabbitTemplate rabbitTemplate;

    @RabbitListener(queues = RabbitMQConfig.ORDER_QUEUE)
    public void handleOrder(Map<String, Object> message, Message rawMessage, Channel channel) throws IOException {
        long deliveryTag = rawMessage.getMessageProperties().getDeliveryTag();
        Object orderId = message.get("orderId");
        try {
            VoucherOrder voucherOrder = new VoucherOrder()
                    .setId(toLong(orderId))
                    .setUserId(toLong(message.get("userId")))
                    .setVoucherId(toLong(message.get("voucherId")));
            voucherOrderService.createVoucherOrder(voucherOrder);
            channel.basicAck(deliveryTag, false);
        } catch (Exception e) {
            log.error("消费秒杀订单失败，orderId=" + orderId, e);
            try {
                // 转投重试队列或死信队列后确认原消息，避免重复消费
                retryOrDeadLetter(message, rawMessage);
                channel.basicAck(deliveryTag, false);
            } catch (Exception ex) {
                // 转投失败（如MQ不可用），消息重回队列，避免丢失
                log.error("消息转投失败，重新入队，orderId=" + orderId, ex);
                channel.basicNack(deliveryTag, false, true);
            }
        }
    }

    private void retryOrDeadLetter(Map<String, Object> message, Message rawMessage) {
        Object headerValue = rawMessage.getMessageProperties().getHeaders().get(RabbitMQConfig.RETRY_HEADER);
        int retryCount = headerValue instanceof Number ? ((Number) headerValue).intValue() : 0;
        if (retryCount < RabbitMQConfig.MAX_RETRY) {
            int nextRetry = retryCount + 1;
            // 发到重试队列，TTL到期后由死信交换机转回业务队列
            rabbitTemplate.convertAndSend("", RabbitMQConfig.RETRY_QUEUE, message, m -> {
                m.getMessageProperties().setHeader(RabbitMQConfig.RETRY_HEADER, nextRetry);
                return m;
            });
            log.warn("订单消息进入重试队列，第" + nextRetry + "次，orderId=" + message.get("orderId"));
        } else {
            log.error("订单消息重试" + RabbitMQConfig.MAX_RETRY + "次仍失败，进入死信队列，orderId=" + message.get("orderId"));
            rabbitTemplate.convertAndSend("", RabbitMQConfig.DLQ, message);
        }
    }

    private Long toLong(Object value) {
        return value == null ? null : ((Number) value).longValue();
    }
}
