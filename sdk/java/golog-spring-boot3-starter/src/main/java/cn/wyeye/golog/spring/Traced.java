package cn.wyeye.golog.spring;

import cn.wyeye.golog.SpanKind;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a method that should be wrapped in a goLogs span
 * (docs/sdk-design.md §3).
 *
 * <pre>{@code
 * @Traced("inventory.reserve")
 * public void reserve(long sku, int qty) { ... }
 *
 * @Traced(kind = SpanKind.CLIENT)
 * public Quote quote(long sku) { ... }
 * }</pre>
 *
 * <p>The span is named after {@link #name()} (or {@link #value()} when
 * {@code name} is empty), falling back to {@code SimpleClassName.methodName}.
 * Thrown exceptions mark the span ERROR and are re-thrown; a
 * {@code CompletableFuture} return value keeps the span open until the future
 * completes.</p>
 *
 * <p>Requires AspectJ auto-proxying (add {@code spring-boot-starter-aop}); the
 * starter registers the aspect only when {@code org.aspectj.lang.annotation.Aspect}
 * is on the classpath.</p>
 */
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface Traced {

    /** Span name; empty falls back to {@link #name()} and then to the method name. */
    String value() default "";

    /** Span name; takes precedence over {@link #value()} when set. */
    String name() default "";

    /** Span kind, {@code INTERNAL} by default. */
    SpanKind kind() default SpanKind.INTERNAL;
}
