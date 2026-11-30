package com.payguard.fraud.support;

import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * A Redis template wired straight to the shared container, for tests that do not need a Spring context.
 */
public final class RedisTestSupport {

    private static StringRedisTemplate template;

    private RedisTestSupport() {
    }

    public static synchronized StringRedisTemplate template() {
        if (template == null) {
            var container = SharedContainers.redis();
            LettuceConnectionFactory factory =
                    new LettuceConnectionFactory(container.getHost(), container.getMappedPort(6379));
            factory.afterPropertiesSet();
            StringRedisTemplate created = new StringRedisTemplate(factory);
            created.afterPropertiesSet();
            template = created;
        }
        return template;
    }
}
