package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.TraceContextHolder;
import org.springframework.core.task.TaskDecorator;

/**
 * {@code TaskDecorator} that carries the submitting thread's tracing context
 * into the worker thread (docs/sdk-design.md §1.6, §3).
 *
 * <p>Long-running executors should capture the context at <em>submit</em> time,
 * not at construction time — that is what {@link TraceContextHolder#wrap(Runnable)}
 * does here. Every task restores the pool thread's previous context
 * afterwards, so thread reuse cannot leak ids.</p>
 */
public class GologTaskDecorator implements TaskDecorator {

    @Override
    public Runnable decorate(Runnable runnable) {
        if (runnable == null) {
            return null;
        }
        return TraceContextHolder.wrap(runnable);
    }
}
