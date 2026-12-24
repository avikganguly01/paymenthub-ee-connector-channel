package org.mifos.connector.channel.zeebe;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Status;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mifos.connector.channel.recording.ChannelRecording;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;

class ZeebeWorkersTest extends ChannelRecording {

    @Test
    void noMoreJobsThanThreads() {
        assertThat(ZEEBE.jobTypes().stream().mapToInt(ZEEBE::maxJobsActive).sum()).isLessThanOrEqualTo(1000);
    }

    @Test
    void aMessageWithoutATransactionIdStopsForAPersonAtOnce() {
        Outcome outcome = ZEEBE.run("send-payee-success-to-channel", Map.of());

        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).isEqualTo("Zeebe variable 'transactionId' is missing");
    }

    @Test
    void aMessageIsSentOncePerTransactionAndJobType() {
        ZEEBE.run("send-payee-success-to-channel", Map.of("transactionId", "t-1"));
        assertThat(ZEEBE.messages().getFirst().messageId()).isEqualTo("t-1-send-payee-success-to-channel");

        ZEEBE.failMessages(Status.Code.ALREADY_EXISTS);
        assertThat(ZEEBE.run("send-payee-success-to-channel", Map.of("transactionId", "t-1")).completed()).isNotNull();
    }
}
