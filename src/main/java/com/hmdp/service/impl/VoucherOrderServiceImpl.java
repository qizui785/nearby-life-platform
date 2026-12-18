package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.config.RabbitMQConfig;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {
    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RabbitTemplate rabbitTemplate;

    private static final String STOCK_KEY_PREFIX = "seckill:stock:";
    private static final String ORDER_KEY_PREFIX = "seckill:order:";

    private static final DefaultRedisScript<Long> SERCKILL_SCRIPT;

    static {
        SERCKILL_SCRIPT = new DefaultRedisScript<>();
        SERCKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SERCKILL_SCRIPT.setResultType(Long.class);
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        Long orderId = redisIdWorker.nextId("order");
        //1.执行lua脚本：校验库存、一人一单，并预扣库存
        Long result = stringRedisTemplate.execute(
                SERCKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        int r = result.intValue();
        //2.判断结果是否为0
        if (r != 0) {
            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
        }
        //3.投递消息到MQ，投递失败则回滚Redis预扣
        if (!sendOrderMessage(voucherId, userId, orderId)) {
            return Result.fail("下单失败，请重试");
        }
        //4.返回订单id
        return Result.ok(orderId);
    }

    /**
     * 投递订单消息；同步异常返回false，异步确认失败通过回调回滚
     */
    private boolean sendOrderMessage(Long voucherId, Long userId, Long orderId) {
        Map<String, Object> message = new HashMap<>(4);
        message.put("orderId", orderId);
        message.put("userId", userId);
        message.put("voucherId", voucherId);

/**
 * 订单消息投递失败回调
 */
        // 关联订单id，用于回调确认, 回调确认失败时，回滚Redis预扣, 并记录日志
        CorrelationData correlationData = new CorrelationData(orderId.toString());// 关联订单id
        
        correlationData.getFuture().addCallback(confirm -> {
            if (confirm == null || !confirm.isAck() || correlationData.getReturnedMessage() != null) {
                log.error("订单消息投递失败，回滚Redis预扣。orderId=" + orderId);
                rollbackRedis(voucherId, userId);
            }
        }
        // 异步异常回调
        , ex -> {
            log.error("订单消息投递异常，回滚Redis预扣。orderId=" + orderId, ex);
            rollbackRedis(voucherId, userId);
        });

        try {
            // 投递订单消息到MQ
            rabbitTemplate.convertAndSend(
                    // 交换机, 秒杀订单交换机, 用于路由到秒杀订单队列, 并根据路由key路由到指定队列
                    RabbitMQConfig.SECKILL_EXCHANGE,
                    // 路由key，指定路由到哪个队列，默认路由到所有队列
                    RabbitMQConfig.ORDER_ROUTING_KEY,// 秒杀订单路由key
                    message,// 订单消息
                    // 消息头：关联订单id, 用于回调确认
                    m -> {
                        // 用消息id标识订单，便于排查
                        m.getMessageProperties().setMessageId(orderId.toString());
                        return m;
                    },
                    correlationData);
            return true;
        } catch (Exception e) {
            log.error("发送订单消息异常，回滚Redis预扣。orderId=" + orderId, e);
            rollbackRedis(voucherId, userId);
            return false;
        }
    }

    /**
     * 回补Redis库存并移除用户下单标记
     */
    private void rollbackRedis(Long voucherId, Long userId) {
        stringRedisTemplate.opsForValue().increment(STOCK_KEY_PREFIX + voucherId);
        stringRedisTemplate.opsForSet().remove(ORDER_KEY_PREFIX + voucherId, userId.toString());
    }


    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        // 创建锁对象，作为数据库唯一索引之外的一道保险
        RLock redisLock = redissonClient.getLock("lock:order:" + userId);
        // 尝试获取锁
        boolean isLock = redisLock.tryLock();
        if (!isLock) {
            // 获取锁失败，交给MQ重试
            throw new IllegalStateException("获取锁失败，稍后重试");
        }

        try {
            // 5.1.查询订单
            int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
            // 5.2.判断是否存在，已存在说明消息重复投递，直接返回（幂等）
            if (count > 0) {
                log.debug("订单已存在，忽略重复消息。userId=" + userId + ", voucherId=" + voucherId);
                return;
            }

            // 6.扣减库存
            boolean success = seckillVoucherService.update()
                    .setSql("stock = stock - 1")
                    .eq("voucher_id", voucherId).gt("stock", 0)
                    .update();
            if (!success) {
                // 数据库库存不足，说明Redis预扣与数据库不一致，回补Redis
                log.error("数据库库存不足，回补Redis库存。voucherId=" + voucherId);
                rollbackRedis(voucherId, userId);
                return;
            }

            // 7.创建订单
            save(voucherOrder);
        } finally {
            // 释放锁
            redisLock.unlock();
        }
    }
}
