package org.mifos.connector.channel.service;

import java.util.List;
import java.util.Optional;
import org.mifos.connector.channel.properties.TenantImplementation;
import org.mifos.connector.channel.properties.TenantImplementationProperties;
import org.mifos.connector.exceptionmapper.UnknownTenantException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Which workflow a tenant uses, and whether the tenant is known. */
@Component
class TenantFlows {

    private final List<String> dfspIds;
    private final TenantImplementationProperties implementations;

    TenantFlows(@Value("#{'${dfspids}'.split(',')}") List<String> dfspIds, TenantImplementationProperties implementations) {
        this.dfspIds = dfspIds;
        this.implementations = implementations;
    }

    void requireKnown(String tenant) {
        if (tenant == null || !dfspIds.contains(tenant)) {
            throw new UnknownTenantException(tenant);
        }
    }

    /** The tenant's own workflow from {@code bpmns.tenants}; empty for the default one. */
    Optional<String> flow(String tenant, String useCase) {
        for (TenantImplementation implementation : implementations.getTenants()) {
            if (implementation.getId().equals(tenant)) {
                return Optional.ofNullable(implementation.getFlows().get(useCase)).filter(flow -> !flow.equals("default"));
            }
        }
        return Optional.empty();
    }
}
