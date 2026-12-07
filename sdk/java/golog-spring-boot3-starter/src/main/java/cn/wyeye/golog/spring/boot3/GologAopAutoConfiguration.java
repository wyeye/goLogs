package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link TracedAspect} when AspectJ is on the classpath
 * (docs/sdk-design.md §3).
 *
 * <p>AspectJ auto-proxying is provided by Boot's {@code AopAutoConfiguration}
 * (part of {@code spring-boot-starter-aop}); the aspect is not registered
 * without it. Disable with {@code golog.aop.enabled=false}.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"org.aspectj.lang.annotation.Aspect",
        "org.aspectj.lang.ProceedingJoinPoint"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.aop", name = "enabled", matchIfMissing = true)
public class GologAopAutoConfiguration {

    /** The {@code @Traced} aspect. */
    @Bean
    @ConditionalOnMissingBean(TracedAspect.class)
    public TracedAspect gologTracedAspect(Golog client) {
        return new TracedAspect(client);
    }
}
