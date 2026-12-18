package com.hmdp.service.impl;

import cn.hutool.core.util.BooleanUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.Follow;
import com.hmdp.mapper.FollowMapper;
import com.hmdp.service.IFollowService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.UserHolder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class FollowServiceImpl extends ServiceImpl<FollowMapper, Follow> implements IFollowService {

    @Autowired
    private StringRedisTemplate stringRedisTemplate;


    /**
     * 关注，用redis set判断是否关注
     * @param followUserId
     * @param isFollow
     * @return
     */
    public Result follow(Long followUserId,Boolean isFollow) {
        Long userId = UserHolder.getUser().getId();
        String key = "follow:" + userId;
        // 判断redis里是否存在
        Boolean isMember = stringRedisTemplate.opsForSet().isMember(key, followUserId.toString());
        if(BooleanUtil.isTrue(isMember)){
            // 取关
            remove(lambdaQuery()
                    .eq(Follow::getUserId, userId)
                    .eq(Follow::getFollowUserId, followUserId)
                    .getWrapper());
            stringRedisTemplate.opsForSet().remove(key, followUserId.toString());
        }else{
            // 关注
            Follow follow = new Follow();
            follow.setUserId(userId);
            follow.setFollowUserId(followUserId);
            follow.setCreateTime(LocalDateTime.now());
            save(follow);
            stringRedisTemplate.opsForSet().add(key, followUserId.toString());
        }
        return Result.ok();
    }

    /**
     * 是否关注
     * @param followUserId
     * @return
     */
    public Result isFollow(Long followUserId) {
        Long userId = UserHolder.getUser().getId();
        String key = "follow:" + userId;
        Boolean isMember = stringRedisTemplate.opsForSet().isMember(key, followUserId.toString());
        return Result.ok(isMember);
    }

}
