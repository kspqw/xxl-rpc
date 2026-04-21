package com.xxl.rpc.core.register.impl;

import com.alibaba.fastjson2.JSON;
import com.xxl.rpc.core.boot.XxlRpcBootstrap;
import com.xxl.rpc.core.register.Register;
import com.xxl.rpc.core.register.entity.RegisterInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Redis实现的注册中心
 *
 * @author xxl-rpc
 */
public class RedisRegister extends Register {
    private static final Logger logger = LoggerFactory.getLogger(RedisRegister.class);

    // Redis Key前缀
    private static final String KEY_PREFIX_REGISTRY = "xxl-rpc:registry:";
    private static final String KEY_PREFIX_INSTANCE = "xxl-rpc:instance:";

    // 心跳间隔（秒）
    private static final int HEARTBEAT_INTERVAL = 30;

    // TTL（秒）：超过这个时间没有心跳则自动清理
    private static final int INSTANCE_TTL = 60;

    // RedisTemplate
    private StringRedisTemplate redisTemplate;

    // XxlRpcBootstrap
    private XxlRpcBootstrap rpcBootstrap;

    // 本地注册的实例列表（用于心跳）
    private volatile TreeSet<RegisterInstance> localInstances = new TreeSet<>();

    // 停止标志
    private volatile boolean toStop = false;

    // 心跳线程
    private Thread heartbeatThread;

    /**
     * 构造函数
     */
    public RedisRegister() {
    }

    public RedisRegister(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /**
     * 设置RedisTemplate
     */
    public void setRedisTemplate(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    // ==================== 启动和停止 ====================

    @Override
    public void start(XxlRpcBootstrap rpcBootstrap) {
        this.rpcBootstrap = rpcBootstrap;

        if (redisTemplate == null) {
            logger.error(">>>>>>>>>>> xxl-rpc, RedisRegister start fail, redisTemplate is null.");
            return;
        }

        // 启动心跳线程
        heartbeatThread = startHeartbeatThread();
        logger.info(">>>>>>>>>>> xxl-rpc, RedisRegister started.");
    }

    @Override
    public void stop() {
        toStop = true;

        // 注销所有本地实例
        for (RegisterInstance instance : localInstances) {
            unregister(instance);
        }

        // 停止心跳线程
        if (heartbeatThread != null) {
            try {
                if (heartbeatThread.getState() != Thread.State.TERMINATED) {
                    heartbeatThread.interrupt();
                    heartbeatThread.join();
                }
            } catch (InterruptedException e) {
                logger.error("RedisRegister stop error: {}", e.getMessage(), e);
            }
        }

        logger.info(">>>>>>>>>>> xxl-rpc, RedisRegister stopped.");
    }

    // ==================== 注册和注销 ====================

    @Override
    public boolean register(RegisterInstance instance) {
        try {
            // 1. 验证参数
            if (instance == null
                    || instance.getAppname() == null
                    || instance.getIp() == null
                    || instance.getPort() <= 0) {
                return false;
            }

            // 2. 构造Redis Key
            String registryKey = buildRegistryKey(
                    instance.getEnv() != null ? instance.getEnv() : rpcBootstrap.getBaseConfig().getEnv(),
                    instance.getAppname()
            );
            String instanceKey = buildInstanceKey(
                    instance.getEnv() != null ? instance.getEnv() : rpcBootstrap.getBaseConfig().getEnv(),
                    instance.getIp(),
                    instance.getPort()
            );

            // 3. 添加到Set
            String instanceValue = instance.getIp() + ":" + instance.getPort();
            redisTemplate.opsForSet().add(registryKey, instanceValue);

            // 4. 设置TTL（自动过期）
            redisTemplate.expire(registryKey, INSTANCE_TTL, TimeUnit.SECONDS);

            // 5. 存储实例详情
            redisTemplate.opsForValue().set(
                    instanceKey,
                    JSON.toJSONString(instance),
                    INSTANCE_TTL,
                    TimeUnit.SECONDS
            );

            // 6. 添加到本地列表（用于心跳）
            localInstances.add(instance);

            logger.info(">>>>>>>>>>> xxl-rpc, RedisRegister register success: {}", instance);
            return true;

        } catch (Exception e) {
            logger.error(">>>>>>>>>>> xxl-rpc, RedisRegister register error: {}", e.getMessage(), e);
            return false;
        }
    }

    @Override
    public boolean unregister(RegisterInstance instance) {
        try {
            // 1. 验证参数
            if (instance == null || instance.getAppname() == null) {
                return false;
            }

            // 2. 构造Redis Key
            String env = instance.getEnv() != null ? instance.getEnv() :
                    (rpcBootstrap != null ? rpcBootstrap.getBaseConfig().getEnv() : "default");
            String registryKey = buildRegistryKey(env, instance.getAppname());
            String instanceKey = buildInstanceKey(env, instance.getIp(), instance.getPort());

            // 3. 从Set中移除
            String instanceValue = instance.getIp() + ":" + instance.getPort();
            redisTemplate.opsForSet().remove(registryKey, instanceValue);

            // 4. 删除实例详情
            redisTemplate.delete(instanceKey);

            // 5. 从本地列表移除
            localInstances.remove(instance);

            logger.info(">>>>>>>>>>> xxl-rpc, RedisRegister unregister success: {}", instance);
            return true;

        } catch (Exception e) {
            logger.error(">>>>>>>>>>> xxl-rpc, RedisRegister unregister error: {}", e.getMessage(), e);
            return false;
        }
    }

    // ==================== 服务发现 ====================

    @Override
    public Map<String, TreeSet<RegisterInstance>> discovery(Set<String> appnameList) {
        Map<String, TreeSet<RegisterInstance>> result = new HashMap<>();

        if (appnameList == null || appnameList.isEmpty()) {
            return result;
        }

        // 批量查询
        for (String appname : appnameList) {
            TreeSet<RegisterInstance> instances = discovery(appname);
            if (instances != null && !instances.isEmpty()) {
                result.put(appname, instances);
            }
        }

        return result;
    }

    @Override
    public TreeSet<RegisterInstance> discovery(String appname) {
        try {
            // 1. 验证参数
            if (appname == null || appname.isEmpty()) {
                return null;
            }

            // 2. 构造Redis Key
            String env = rpcBootstrap != null ? rpcBootstrap.getBaseConfig().getEnv() : "default";
            String registryKey = buildRegistryKey(env, appname);

            // 3. 从Redis获取所有实例
            Set<String> instanceSet = redisTemplate.opsForSet().members(registryKey);

            if (instanceSet == null || instanceSet.isEmpty()) {
                return null;
            }

            // 4. 解析实例列表
            TreeSet<RegisterInstance> instances = new TreeSet<>();
            for (String instanceValue : instanceSet) {
                String[] parts = instanceValue.split(":");
                if (parts.length == 2) {
                    try {
                        String ip = parts[0];
                        int port = Integer.parseInt(parts[1]);

                        // 获取扩展信息
                        String instanceKey = buildInstanceKey(env, ip, port);
                        String json = redisTemplate.opsForValue().get(instanceKey);

                        RegisterInstance instance = new RegisterInstance(
                                env,
                                appname,
                                ip,
                                port,
                                json != null ? json : null
                        );

                        instances.add(instance);
                    } catch (NumberFormatException e) {
                        logger.warn("Invalid instance value: {}", instanceValue);
                    }
                }
            }

            logger.debug(">>>>>>>>>>> xxl-rpc, RedisRegister discovery success, appname:{}, instances:{}", appname, instances);
            return instances;

        } catch (Exception e) {
            logger.error(">>>>>>>>>>> xxl-rpc, RedisRegister discovery error: {}", e.getMessage(), e);
            return null;
        }
    }

    // ==================== 心跳线程 ====================

    private Thread startHeartbeatThread() {
        Thread thread = new Thread(() -> {
            while (!toStop) {
                try {
                    // 遍历本地实例，发送心跳
                    for (RegisterInstance instance : localInstances) {
                        try {
                            String env = instance.getEnv() != null ? instance.getEnv() :
                                    (rpcBootstrap != null ? rpcBootstrap.getBaseConfig().getEnv() : "default");
                            String registryKey = buildRegistryKey(env, instance.getAppname());
                            String instanceKey = buildInstanceKey(env, instance.getIp(), instance.getPort());

                            // 续期TTL
                            redisTemplate.expire(registryKey, INSTANCE_TTL, TimeUnit.SECONDS);
                            redisTemplate.expire(instanceKey, INSTANCE_TTL, TimeUnit.SECONDS);

                            logger.debug(">>>>>>>>>>> xxl-rpc, RedisRegister heartbeat success: {}", instance);

                        } catch (Exception e) {
                            logger.error(">>>>>>>>>>> xxl-rpc, RedisRegister heartbeat error for {}: {}",
                                    instance, e.getMessage());
                        }
                    }

                    // 休眠
                    Thread.sleep(HEARTBEAT_INTERVAL * 1000L);

                } catch (InterruptedException e) {
                    if (!toStop) {
                        logger.error(">>>>>>>>>>> xxl-rpc, RedisRegister heartbeatThread error: {}",
                                e.getMessage(), e);
                    }
                    break;
                }
            }
            logger.info(">>>>>>>>>>> xxl-rpc, RedisRegister heartbeatThread finished.");
        });

        thread.setDaemon(true);
        thread.setName("xxl-rpc-RedisRegister-heartbeatThread");
        thread.start();

        return thread;
    }

    // ==================== 工具方法 ====================

    /**
     * 构造注册表Key
     */
    private String buildRegistryKey(String env, String appname) {
        return KEY_PREFIX_REGISTRY + env + ":" + appname;
    }

    /**
     * 构造实例详情Key
     */
    private String buildInstanceKey(String env, String ip, int port) {
        return KEY_PREFIX_INSTANCE + env + ":" + ip + ":" + port;
    }
}
