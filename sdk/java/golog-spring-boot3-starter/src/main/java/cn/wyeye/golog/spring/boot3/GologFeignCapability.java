package cn.wyeye.golog.spring.boot3;

import cn.wyeye.golog.Golog;
import feign.Capability;
import feign.Client;

/**
 * Feign {@link Capability} that decorates the {@code feign.Client} with
 * {@link GologFeignClient}, giving full CLIENT spans (status, errors) for
 * OpenFeign calls (docs/sdk-design.md §3).
 *
 * <p>Plain feign-core:</p>
 *
 * <pre>{@code
 * Feign.builder()
 *      .addCapability(new GologFeignCapability(Golog.get()))
 *      .target(Api.class, "https://inventory");
 * }</pre>
 *
 * <p>Spring Cloud OpenFeign picks up {@code Capability} beans automatically;
 * the starter registers one when Feign is on the classpath.</p>
 */
public class GologFeignCapability implements Capability {

    private final Golog golog;
    private final String peerService;

    public GologFeignCapability(Golog golog) {
        this(golog, null);
    }

    /**
     * @param peerService optional logical downstream name recorded as
     *                    {@code peer.service} on the CLIENT span
     */
    public GologFeignCapability(Golog golog, String peerService) {
        this.golog = golog;
        this.peerService = peerService;
    }

    @Override
    public Client enrich(Client client) {
        if (client == null || client instanceof GologFeignClient) {
            return client;
        }
        return new GologFeignClient(golog, client, peerService);
    }

    /** The goLogs client used by the decorator. */
    public Golog golog() {
        return golog;
    }
}
