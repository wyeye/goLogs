package cn.wyeye.golog.spring.boot2;

import cn.wyeye.golog.Golog;
import okhttp3.Interceptor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * OkHttp propagation and CLIENT spans (docs/sdk-design.md §3).
 *
 * <p>The interceptor bean is not applied automatically (an
 * {@code OkHttpClient} is usually built by the application): inject it or use
 * {@link GologOkHttp#interceptor()} and add it to the client:</p>
 *
 * <pre>{@code
 * @Bean
 * OkHttpClient okHttpClient(Interceptor gologOkHttpInterceptor) {
 *     return new OkHttpClient.Builder().addInterceptor(gologOkHttpInterceptor).build();
 * }
 * }</pre>
 *
 * <p>Disable with {@code golog.client.ok-http.enabled=false}.</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnClass(name = {"okhttp3.Interceptor", "okhttp3.OkHttpClient"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.client", name = {"enabled", "ok-http.enabled"},
        matchIfMissing = true)
public class GologOkHttpAutoConfiguration {

    /** The OkHttp interceptor bean, ready to be added to an {@code OkHttpClient}. */
    @Bean
    @ConditionalOnMissingBean(name = "gologOkHttpInterceptor")
    public Interceptor gologOkHttpInterceptor(Golog client) {
        return new GologOkHttp(client);
    }
}
