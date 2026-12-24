package org.mifos.connector.channel.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import jakarta.validation.Validation;
import java.util.List;
import org.mifos.connector.channel.config.BpmnFlowProperties;
import org.mifos.connector.channel.config.DestinationProperties;
import org.mifos.connector.channel.config.MpesaNotificationProperties;
import org.mifos.connector.channel.properties.TenantImplementationProperties;
import org.mifos.connector.channel.utils.AMSProps;
import org.mifos.connector.channel.utils.AMSUtils;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.springframework.test.util.ReflectionTestUtils;

/** The payment services without the application around them, for the tenants greenbank and bluebank. */
public final class TestServices {

    private static final BpmnFlowProperties FLOWS = new BpmnFlowProperties("transfer-{dfspid}", "special-{dfspid}", "", "request-{dfspid}",
            "party-{dfspid}", "{ps}_{ams}-{dfspid}", "", "", "", "", "", "", "");

    private TestServices() {}

    public static ZeebeProcessStarter starter(ZeebeClient zeebe) {
        ZeebeProcessStarter starter = new ZeebeProcessStarter();
        ReflectionTestUtils.setField(starter, "zeebeClient", zeebe);
        ReflectionTestUtils.setField(starter, "transactionIdLength", -1);
        return starter;
    }

    public static TransferService transfers(ZeebeProcessStarter starter) {
        return new TransferService(tenants(), FLOWS, new DestinationProperties("greenbank"),
                Validation.buildDefaultValidatorFactory().getValidator(), new ObjectMapper(), starter);
    }

    public static CollectionService collections(ZeebeProcessStarter starter) {
        AMSProps billers = new AMSProps();
        billers.setGroups(List.of());
        AMSUtils ams = new AMSUtils();
        ReflectionTestUtils.setField(ams, "amsProps", billers);
        return new CollectionService(tenants(), FLOWS, new MpesaNotificationProperties(new MpesaNotificationProperties.Success(false),
                new MpesaNotificationProperties.Failure(false)), "PT1S", ams, starter);
    }

    private static TenantFlows tenants() {
        TenantImplementationProperties flows = new TenantImplementationProperties();
        flows.setTenants(List.of());
        return new TenantFlows(List.of("greenbank", "bluebank"), flows);
    }
}
