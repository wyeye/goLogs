package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import cn.wyeye.golog.servlet.jakarta.GologFilter;
import cn.wyeye.golog.servlet.jakarta.RouteNamer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.core.Ordered;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests of the servlet filter registration. */
class GologWebAutoConfigurationTest {

    private final WebApplicationContextRunner runner = new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    GologAutoConfiguration.class, GologWebAutoConfiguration.class))
            .withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                    "golog.service=svc");

    @AfterEach
    void tearDown() {
        Golog.shutdown(0L);
    }

    @Test
    void registersFilterWithHighestPrecedence() {
        runner.run(context -> {
            assertThat(context).hasSingleBean(FilterRegistrationBean.class);
            FilterRegistrationBean<?> registration = context.getBean(FilterRegistrationBean.class);
            assertEquals(Ordered.HIGHEST_PRECEDENCE + 10, registration.getOrder());
            assertTrue(registration.getUrlPatterns().contains("/*"));
            assertNotNull(registration.getFilter());
            assertTrue(registration.getFilter() instanceof GologFilter);

            GologFilter filter = (GologFilter) registration.getFilter();
            assertSame(context.getBean(Golog.class), filter.client());
            assertTrue(filter.excludeMatcher().matches("/actuator/health"));
            assertTrue(filter.excludeMatcher().matches("/assets/app.css"));
            assertTrue(!filter.excludeMatcher().matches("/api/orders"));
        });
    }

    @Test
    void respectsTheExcludePathsProperty() {
        runner.withPropertyValues("golog.web.exclude-paths=/internal/**,/ping").run(context -> {
            GologFilter filter = (GologFilter) context.getBean(FilterRegistrationBean.class).getFilter();
            assertTrue(filter.excludeMatcher().matches("/internal/metrics"));
            assertTrue(filter.excludeMatcher().matches("/ping"));
            // The built-in defaults are replaced, not extended.
            assertTrue(!filter.excludeMatcher().matches("/actuator/health"));
        });
    }

    @Test
    void emptyExcludeListTracesEverything() {
        runner.withPropertyValues("golog.web.exclude-paths=").run(context -> {
            GologFilter filter = (GologFilter) context.getBean(FilterRegistrationBean.class).getFilter();
            assertTrue(filter.excludeMatcher().isEmpty());
        });
    }

    @Test
    void customRouteNamerWins() {
        runner.withBean("myRouteNamer", RouteNamer.class, () -> new RouteNamer() {
            @Override
            public String route(jakarta.servlet.http.HttpServletRequest request) {
                return "/custom";
            }
        }).run(context -> {
            GologFilter filter = (GologFilter) context.getBean(FilterRegistrationBean.class).getFilter();
            assertNotNull(filter.routeNamer());
            assertEquals("/custom", filter.routeNamer().route(null));
        });
    }

    @Test
    void filterCanBeDisabled() {
        runner.withPropertyValues("golog.web.enabled=false").run(context ->
                assertThat(context).doesNotHaveBean(FilterRegistrationBean.class));
    }

    @Test
    void notRegisteredOutsideWebApplications() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        GologAutoConfiguration.class, GologWebAutoConfiguration.class))
                .withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                        "golog.service=svc")
                .run(context -> assertThat(context).doesNotHaveBean(GologWebAutoConfiguration.class));
    }

    @Test
    void notRegisteredForReactiveWebApplications() {
        new ReactiveWebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        GologAutoConfiguration.class, GologWebAutoConfiguration.class))
                .withPropertyValues("golog.endpoint=http://127.0.0.1:1", "golog.api-key=key",
                        "golog.service=svc")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(FilterRegistrationBean.class);
                    // The client side features are still configured.
                    assertThat(context).hasSingleBean(Golog.class);
                });
    }
}
