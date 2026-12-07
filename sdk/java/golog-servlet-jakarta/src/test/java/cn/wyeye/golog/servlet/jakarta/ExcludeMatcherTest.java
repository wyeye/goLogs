package cn.wyeye.golog.servlet.jakarta;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for the ant-style exclude matcher. */
class ExcludeMatcherTest {

    @Test
    void exactPatterns() {
        ExcludeMatcher matcher = ExcludeMatcher.of("/health", "/favicon.ico");
        assertTrue(matcher.matches("/health"));
        assertTrue(matcher.matches("/favicon.ico"));
        assertFalse(matcher.matches("/health/deep"));
        assertFalse(matcher.matches("/orders"));
    }

    @Test
    void prefixPatterns() {
        ExcludeMatcher matcher = ExcludeMatcher.of("/actuator/**");
        assertTrue(matcher.matches("/actuator"));
        assertTrue(matcher.matches("/actuator/"));
        assertTrue(matcher.matches("/actuator/health/liveness"));
        assertFalse(matcher.matches("/actuators"));
        assertFalse(matcher.matches("/actuatorx/health"));
    }

    @Test
    void suffixPatterns() {
        ExcludeMatcher matcher = ExcludeMatcher.of("*.css", "*.map");
        assertTrue(matcher.matches("/static/app.css"));
        assertTrue(matcher.matches("/app.css"));
        assertTrue(matcher.matches("/app.js.map"));
        assertFalse(matcher.matches("/css"));
        assertFalse(matcher.matches("/orders.css.json"));
    }

    @Test
    void segmentWildcards() {
        ExcludeMatcher matcher = ExcludeMatcher.of("/static/*.js", "/v1/*/health");
        assertTrue(matcher.matches("/static/app.js"));
        assertFalse(matcher.matches("/static/nested/app.js"));
        assertTrue(matcher.matches("/v1/orders/health"));
    }

    @Test
    void leadingSlashIsOptional() {
        ExcludeMatcher matcher = ExcludeMatcher.of("health", "/actuator/**");
        assertTrue(matcher.matches("/health"));
        assertTrue(matcher.matches("health"));
        assertTrue(matcher.matches("actuator/metrics"));
    }

    @Test
    void csvValuesAreSplitAndBlanksIgnored() {
        ExcludeMatcher matcher = ExcludeMatcher.of(" /a , ,/b ");
        assertEquals(Arrays.asList("/a", "/b"), matcher.patterns());
        assertTrue(matcher.matches("/a"));
        assertTrue(matcher.matches("/b"));
    }

    @Test
    void emptyMatcherMatchesNothing() {
        assertTrue(ExcludeMatcher.empty().isEmpty());
        assertFalse(ExcludeMatcher.empty().matches("/anything"));
        assertFalse(ExcludeMatcher.empty().matches(null));
        assertFalse(ExcludeMatcher.of("/a").matches(null));
    }

    @Test
    void defaultsCoverProbesAndStaticResources() {
        ExcludeMatcher defaults = ExcludeMatcher.of(GologFilter.DEFAULT_EXCLUDE_PATHS);
        assertTrue(defaults.matches("/actuator/health"));
        assertTrue(defaults.matches("/health"));
        assertTrue(defaults.matches("/favicon.ico"));
        assertTrue(defaults.matches("/assets/main.css"));
        assertTrue(defaults.matches("/assets/main.js"));
        assertFalse(defaults.matches("/api/v1/orders"));
    }
}
