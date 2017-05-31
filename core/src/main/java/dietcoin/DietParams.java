package dietcoin;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Properties;

import org.bitcoinj.params.MainNetParams;

public class DietParams extends MainNetParams {
    private static final String PAR_ADDRSEEDS = "addrSeeds";
    private boolean initialized = false;

    public DietParams() {
        super();
        dnsSeeds = null;
        httpSeeds = null;
        addrSeeds = null;
    }

    public DietParams init(Properties prop) {
        synchronized (this) {
            if (initialized) {
                throw new RuntimeException("How dare you init me multiple times");
            }
            initialized = true;

            for (String addr: prop.getProperty(PAR_ADDRSEEDS).split(", ")) {
                try {
                    String s = InetAddress.getByName(addr).getHostAddress();
                } catch (UnknownHostException e) {
                    e.printStackTrace();
                }
            }
        }
        return this;
    }

    private static DietParams instance = null;
    public static synchronized DietParams get() {
        if (instance == null) {
            instance = new DietParams();
        }
        return instance;
    }
}
