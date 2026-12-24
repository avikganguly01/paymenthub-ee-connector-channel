package org.mifos.connector.channel.service;

import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.github.tomakehurst.wiremock.WireMockServer;
import java.util.List;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.HttpsURLConnection;
import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.config.Client;
import org.mifos.connector.channel.config.ClientProperties;
import org.mifos.connector.channel.config.OperationsProperties;
import org.mifos.connector.channel.config.RestAuthorizationProperties;
import org.mifos.connector.common.webclient.RestClients;

class TokenCallTest {

    @Test
    void aTokenCallLeavesTheProcessWideCheckAlone() throws Exception {
        WireMockServer others = new WireMockServer(options().dynamicPort());
        others.start();
        HostnameVerifier before = HttpsURLConnection.getDefaultHostnameVerifier();
        HostnameVerifier own = mock(HostnameVerifier.class);
        HttpsURLConnection.setDefaultHostnameVerifier(own);
        try {
            others.stubFor(any(anyUrl()).willReturn(okJson("{\"access_token\":\"token-1\",\"content\":[]}")));
            Client client = new Client();
            client.setTenant("greenbank");
            ClientProperties clients = new ClientProperties();
            clients.setClients(List.of(client));
            var operations = new OperationsProperties(others.baseUrl(), true,
                    new OperationsProperties.Endpoint("/transfers?", "/requests?"));
            var authorization = new RestAuthorizationProperties(others.baseUrl(), "Basic x", false, null);

            new TxnStateService(mock(TenantFlows.class), clients, operations, authorization, RestClients.builder().build())
                    .getTxnState("greenbank", "c-1", "transfers");

            assertThat(others.getAllServeEvents()).hasSize(2);
            assertThat(HttpsURLConnection.getDefaultHostnameVerifier()).isSameAs(own);
        } finally {
            HttpsURLConnection.setDefaultHostnameVerifier(before);
            others.stop();
        }
    }
}
