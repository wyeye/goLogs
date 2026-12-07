package cn.wyeye.golog.internal;

/** SDK name/version constants (wire resource {@code sdk} field and User-Agent). */
public final class Sdk {

    /** Artifact/SDK name. */
    public static final String NAME = "golog-java";
    /** SDK version; also reported as {@code sdk}/{@code User-Agent}. */
    public static final String VERSION = "0.1.0";
    /** {@code <name>/<version>} resource and User-Agent value. */
    public static final String ID = NAME + "/" + VERSION;
    /** Protocol {@code resource.lang} value. */
    public static final String LANG = "java";

    private Sdk() {
    }
}
