package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.servlet.jakarta.ExcludeMatcher;
import cn.wyeye.golog.servlet.jakarta.GologFilter;
import cn.wyeye.golog.servlet.jakarta.RouteNamer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;

import jakarta.servlet.DispatcherType;
import java.util.List;

/**
 * Registers the {@link GologFilter} for servlet web applications
 * (docs/sdk-design.md §3).
 *
 * <p>The filter runs with {@code Ordered.HIGHEST_PRECEDENCE + 10}, before
 * security and before the {@code DispatcherServlet}, so that the trace context
 * is available to every component and the {@code X-Trace-Id} header is set
 * before the response is written. It is mapped to {@code /*} for the
 * {@code REQUEST} and {@code ASYNC} dispatcher types; {@code ASYNC} dispatch
 * does not create a second span (the original one ends in an
 * {@code AsyncListener}).</p>
 *
 * <p>A {@link RouteNamer} bean replaces the raw request URI in span names;
 * define your own to get low-cardinality routes without Spring MVC's
 * {@code bestMatchingPattern} (which is still used for {@code http.route} when
 * present).</p>
 *
 * <p>Reactive applications get the client side features only: WebFlux has no
 * servlet filter, and this task does not ship a {@code WebFilter}
 * (docs/sdk-design.md §3).</p>
 */
@AutoConfiguration(after = GologAutoConfiguration.class)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnClass(name = {"cn.wyeye.golog.servlet.jakarta.GologFilter", "jakarta.servlet.Filter"})
@ConditionalOnBean(Golog.class)
@ConditionalOnProperty(prefix = "golog.web", name = "enabled", matchIfMissing = true)
public class GologWebAutoConfiguration {

    /** Default route namer: the raw request URI. */
    @Bean
    @ConditionalOnMissingBean(RouteNamer.class)
    public RouteNamer gologRouteNamer() {
        return RouteNamer.identity();
    }

    /**
     * The servlet filter registration.
     *
     * @param client    the goLogs client
     * @param properties the starter properties ({@code golog.web.exclude-paths})
     * @param routeNamer the optional route namer bean
     */
    @Bean
    @ConditionalOnMissingBean(name = "gologFilterRegistration")
    public FilterRegistrationBean<GologFilter> gologFilterRegistration(
            Golog client, GologProperties properties, ObjectProvider<RouteNamer> routeNamer) {
        GologFilter filter = new GologFilter(client);
        List<String> excludePaths = properties.getWeb().getExcludePaths();
        filter.setExcludeMatcher(excludePaths == null || excludePaths.isEmpty()
                ? ExcludeMatcher.empty()
                : ExcludeMatcher.of(excludePaths));
        RouteNamer namer = routeNamer.getIfAvailable();
        if (namer != null) {
            filter.setRouteNamer(namer);
        }
        FilterRegistrationBean<GologFilter> registration = new FilterRegistrationBean<GologFilter>(filter);
        registration.setName("gologFilter");
        registration.addUrlPatterns("/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
        registration.setDispatcherTypes(DispatcherType.REQUEST, DispatcherType.ASYNC);
        return registration;
    }
}
