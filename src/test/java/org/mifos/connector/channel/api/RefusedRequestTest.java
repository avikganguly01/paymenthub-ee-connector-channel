package org.mifos.connector.channel.api;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mifos.connector.channel.recording.ChannelRecording;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

@ExtendWith(OutputCaptureExtension.class)
class RefusedRequestTest extends ChannelRecording {

    @Test
    void anUnreadableBodyIsNotLogged(CapturedOutput log) {
        Answer answer = post("/channel/transfer", "{\"payer\":{\"name\":Zanzibar", "Platform-TenantId", "greenbank");

        assertThat(answer.status()).isEqualTo(400);
        assertThat(log).doesNotContain("Zanzibar");
    }

    @Test
    void aViolationIsWordedInTheCallersLanguage() {
        Answer answer = post("/channel/transfer", "{\"payer\":{}}", "Platform-TenantId", "greenbank", "Accept-Language", "de");

        assertThat(answer).isEqualTo(json(400, "{\"violations\":[\"amount --- darf nicht null sein\"]}"));
    }
}
