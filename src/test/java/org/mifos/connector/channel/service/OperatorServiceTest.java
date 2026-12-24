package org.mifos.connector.channel.service;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.camunda.zeebe.client.ZeebeClient;
import org.junit.jupiter.api.Test;

class OperatorServiceTest {

    @Test
    void nestedVariablesArrive() {
        ZeebeClient zeebe = mock(ZeebeClient.class, RETURNS_DEEP_STUBS);

        new OperatorService(zeebe).resolveJob("""
                {"incident":{"key":13,"jobKey":12,"elementInstanceKey":11,"newRetries":3},"variables":{"a":{"b":1}}}""");

        verify(zeebe.newSetVariablesCommand(11L)).variables("{\"a\":{\"b\":1}}");
    }

    @Test
    void aBrokenRequestIsNotQuoted() {
        OperatorService operators = new OperatorService(mock(ZeebeClient.class));

        assertThatThrownBy(() -> operators.resolveJob("{\"27710101999\":1,\"27710101999\":2}")).hasNoCause().message()
                .doesNotContain("27710101999");
    }
}
