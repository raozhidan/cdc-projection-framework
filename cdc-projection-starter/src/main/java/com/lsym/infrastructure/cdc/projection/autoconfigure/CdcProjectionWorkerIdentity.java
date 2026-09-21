package com.lsym.infrastructure.cdc.projection.autoconfigure;

import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import java.net.InetAddress;
import java.net.UnknownHostException;

final class CdcProjectionWorkerIdentity {

    private CdcProjectionWorkerIdentity() {
    }

    static String resolveClaimOwner(CdcProjectionProperties properties, Environment environment) {
        String configured = properties.getWorker().getClaimOwner();
        if (StringUtils.hasText(configured)) {
            return configured.trim();
        }
        String appName = environment.getProperty("spring.application.name", "cdc-projection");
        return appName + "#" + resolveHostName();
    }

    private static String resolveHostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "unknown";
        }
    }
}
