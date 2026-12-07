package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.task.ThreadPoolTaskExecutorCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.core.task.TaskDecorator;

/**
 * Async context propagation ({@code @Async}, {@code ThreadPoolTaskExecutor},
 * docs/sdk-design.md §3).
 *
 * <p>Registers a {@link TaskDecorator} and a
 * {@link ThreadPoolTaskExecutorCustomizer} so that Boot's
 * {@code applicationTaskExecutor} (the default {@code @Async} executor) and
 * every {@code ThreadPoolTaskExecutor} built by Boot's builder inherit the
 * submitting thread's trace context. A user-defined {@code TaskDecorator} bean
 * wins.</p>
 *
 * <p>Disable with {@code golog.async.enabled=false}.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"org.springframework.core.task.TaskDecorator",
        "org.springframework.boot.task.ThreadPoolTaskExecutorCustomizer"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.async", name = "enabled", matchIfMissing = true)
public class GologAsyncAutoConfiguration {

    /** Propagates the trace context into pooled threads. */
    @Bean
    @ConditionalOnMissingBean(TaskDecorator.class)
    public TaskDecorator gologTaskDecorator() {
        return new GologTaskDecorator();
    }

    /** Applies the task decorator to Boot's {@code ThreadPoolTaskExecutor}s. */
    @Bean
    @ConditionalOnMissingBean(name = "gologExecutorCustomizer")
    public ThreadPoolTaskExecutorCustomizer gologExecutorCustomizer(
            TaskDecorator taskDecorator) {
        return executor -> executor.setTaskDecorator(taskDecorator);
    }
}
