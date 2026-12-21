package cn.wyeye.golog.internal;

import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Downstream peer attributes for CLIENT spans (docs/protocol.md §3). */
class PeerTest {

    @Test
    void nameIsHostOnlyLowercaseAndWithoutUserinfo() {
        URI uri = URI.create("http://user:hunter2@Downstream.TEST:8443/orders/42?token=SECRET#f");
        assertEquals("downstream.test", Peer.host(uri));
        assertEquals(8443, Peer.port(uri));
        assertNull(Peer.host(URI.create("/relative/path?token=x")));
        assertEquals(-1, Peer.port(URI.create("/relative/path?token=x")));
    }

    @Test
    void ipv6LiteralHasNoBrackets() {
        URI uri = URI.create("http://[2001:DB8::1]:9090/x");
        assertEquals("2001:db8::1", Peer.host(uri));
        assertEquals(9090, Peer.port(uri));
        assertEquals("2001:db8::1", Peer.host(uri.toString()));
    }

    @Test
    void portIsOnlyPresentWhenExplicit() {
        assertEquals(-1, Peer.port(URI.create("http://downstream.test/p")));
        assertEquals("downstream.test", Peer.host(URI.create("http://downstream.test/p")));
    }

    @Test
    void targetIsPathOnlyWithoutQueryOrUserinfo() {
        URI uri = URI.create("http://user:hunter2@downstream.test:8443/orders/42?token=SECRET#frag");
        assertEquals("/orders/42", Peer.target(uri));
        assertEquals("/orders/42", Peer.target(uri.toString()));
        assertEquals("/", Peer.target(URI.create("http://downstream.test")));
        assertEquals("/", Peer.target((URI) null));
    }
}
