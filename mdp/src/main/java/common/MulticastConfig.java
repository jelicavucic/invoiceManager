package common;

import java.net.*;
import java.util.Collections;

public final class MulticastConfig {
    private MulticastConfig() {}

    public static NetworkInterface networkInterface() throws SocketException {
        String name = System.getProperty("multicast.interface");
        if (name != null) {
            NetworkInterface selected = NetworkInterface.getByName(name);
            if (selected == null || !selected.isUp()) throw new SocketException("Neaktivan/nepoznat interfejs: " + name);
            return selected;
        }
        for (NetworkInterface candidate : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            if (candidate.isUp() && !candidate.isLoopback() && candidate.supportsMulticast()
                    && Collections.list(candidate.getInetAddresses()).stream().anyMatch(a -> a instanceof Inet4Address)) {
                return candidate;
            }
        }
        throw new SocketException("Nema aktivnog IPv4 multicast interfejsa. Podesite -Dmulticast.interface=ime");
    }
}
