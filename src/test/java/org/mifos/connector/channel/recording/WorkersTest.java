package org.mifos.connector.channel.recording;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Status;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;

class WorkersTest extends ChannelRecording {

    private static final Map<String, Object> PAYMENT = Map.of("transactionId", "t-1", "amount", "100.10", "errorInformation", "no funds");

    @Test
    void theServiceOpensElevenWorkers() {
        assertThat(ZEEBE.jobTypes()).containsExactlyInAnyOrder("send-error-to-channel", "send-success-to-channel", "notify-operator",
                "notify-ams-failure", "send-unknown-to-channel", "send-payee-success-to-channel", "send-payee-failure-to-channel",
                "invoke-ack-workers", "zeebe-consistency-worker", "validate-transactional-data", "call-transfer-API");
    }

    @ParameterizedTest
    @ValueSource(strings = { "send-success-to-channel", "notify-operator", "notify-ams-failure", "send-unknown-to-channel",
            "zeebe-consistency-worker" })
    void aStepThatOnlyLogsChangesNothing(String jobType) {
        assertThat(after(jobType, PAYMENT)).isEqualTo(PAYMENT);
        assertThat(zeebeCalls()).containsExactly("newCompleteCommand");
    }

    @ParameterizedTest
    @ValueSource(strings = { "no funds", "{\"errorInformation\":{\"errorCode\":\"5001\",\"errorDescription\":\"no funds\"}}" })
    void afterAnErrorTransferCreateFailedIsFalse(String error) {
        Map<String, Object> payment = with(PAYMENT, Map.of("errorInformation", error));

        assertThat(after("send-error-to-channel", payment)).isEqualTo(with(payment, Map.of("transferCreateFailed", false)));
        assertThat(zeebeCalls()).containsExactly("newCompleteCommand");
    }

    @Test
    void today_aPayeesSuccessIsSentAsAFailure() {
        assertTransferResponseSent("send-payee-success-to-channel",
                Map.of("errorInformation", "Custom Error: Failed to deposit!", "transferFailed", true));
    }

    @Test
    void today_aPayeesFailureIsSentAsASuccess() {
        assertTransferResponseSent("send-payee-failure-to-channel", Map.of("transferState", "COMMITTED", "transferFailed", false));
    }

    private void assertTransferResponseSent(String jobType, Map<String, Object> added) {
        assertThat(after(jobType, PAYMENT)).isEqualTo(PAYMENT);

        assertThat(ZEEBE.messages()).hasSize(1);
        Message sent = ZEEBE.messages().getFirst();
        assertThat(sent.name()).isEqualTo("transferResponse");
        assertThat(sent.correlationKey()).isEqualTo("t-1");
        assertThat(sent.timeToLive()).isEqualTo(Duration.ofSeconds(30));
        assertThat(sent.variables()).isEqualTo(with(PAYMENT, added));
        assertThat(zeebeCalls()).containsExactly("newPublishMessageCommand", "newCompleteCommand");
    }

    @ParameterizedTest
    @ValueSource(strings = { "send-payee-success-to-channel", "send-payee-failure-to-channel" })
    void aMessageThatZeebeDoesNotTakeIsTriedAgain(String jobType) {
        ZEEBE.failMessages(Status.Code.UNAVAILABLE);

        assertTriedAgain(ZEEBE.run(jobType, PAYMENT));
        assertThat(ZEEBE.messages()).isEmpty();
    }

    @Test
    void today_theWorkflowsThatShouldAcknowledgeABatchAreNotStarted() {
        Map<String, Object> batch = Map.of("batchId", "b-1", "sampledTransactionIds", List.of("t-1", "t-2"));

        assertThat(after("invoke-ack-workers", batch)).isEqualTo(batch);
        assertThat(zeebeCalls()).containsExactly("newCompleteCommand");
    }

    // validate-transactional-data

    @ParameterizedTest
    @CsvSource({ "27710101999, MSISDN, 27710102999, true", "*120*#+, MSISDN, *120*#+, true", "27710101999, MSISDN, a1, false",
            "27710101999, ACCOUNT_ID, a1, true", "a1, ACCOUNT_ID, 24450523, false" })
    void aPaymentIsValidIfItsPhoneNumbersAre(String payer, String payeeType, String payee, boolean valid) {
        assertValidated(payment("MSISDN", payer, payeeType, payee, "rent"), valid);
    }

    @Test
    void today_aWrongPayerIsValidIfThePayeesPhoneNumberIsRight() {
        assertValidated(payment("MSISDN", "a1", "MSISDN", "27710102999", "rent"), true);
    }

    @Test
    void today_aPayerWithAnAccountIsNeverValid() {
        assertValidated(payment("ACCOUNT_ID", "24450523", "MSISDN", "27710102999", "rent"), false);
    }

    @Test
    void today_aPaymentNotedAsADuplicateIsAlwaysValid() {
        assertValidated(payment("MSISDN", "27710101999", "MSISDN", "a1", "Duplicate Transaction"), true);
    }

    @Test
    void aPaymentThatCannotBeReadIsTriedAgain() {
        assertTriedAgain(ZEEBE.run("validate-transactional-data", Map.of("channelRequest", "{\"payer\":")));
    }

    private void assertValidated(String channelRequest, boolean valid) {
        Map<String, Object> payment = Map.of("transactionId", "t-1", "channelRequest", channelRequest);

        assertThat(after("validate-transactional-data", payment)).isEqualTo(with(payment,
                valid ? Map.of("isTxnValid", true)
                        : Map.of("isTxnValid", false, "errorInformation", "Custom Error: Transaction Invalid", "errorDescription",
                                "Transaction data was wrong or incomplete")));
        assertThat(zeebeCalls()).containsExactly("newCompleteCommand");
    }

    private static String payment(String payerType, String payer, String payeeType, String payee, String note) {
        return """
                {"payer":{"partyIdInfo":{"partyIdType":"%s","partyIdentifier":"%s"}},
                 "payee":{"partyIdInfo":{"partyIdType":"%s","partyIdentifier":"%s"}},"note":"%s"}""".formatted(payerType, payer, payeeType,
                payee, note);
    }

    // call-transfer-API

    private static final Map<String, Object> VOUCHER = Map.of("initiatorFspId", "purplebank", "partyLookupFspId", "bluebank",
            "payerIdentifierType", "MSISDN", "payerIdentifier", "27710101999", "payeePartyIdType", "MSISDN", "payeePartyId", "27710102999",
            "amount", "100.10", "currency", "USD");

    @Test
    void aVoucherStartsItsTransferOnceHoweverOftenTheStepRuns() {
        for (int run = 1; run <= 2; run++) {
            assertThat(with(VOUCHER, completed(ZEEBE.run("call-transfer-API", VOUCHER, 3, 2251799813685301L)))).isEqualTo(
                    with(VOUCHER, Map.of("transferStarted", true, "clientCorrelationId", "8779a8ce-d075-3242-81d2-4d1eba36d911")));
        }

        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand", "newCompleteCommand", "newCompleteCommand");
        assertThat(ZEEBE.started().getFirst().bpmnProcessId()).isEqualTo("PayerFundTransfer-purplebank");
        assertThat(variablesOf(ZEEBE.started().getFirst())).isEqualTo(
                parse("""
                        {"tenantId":"purplebank","initiatorFspId":"purplebank","destinationFspId":"bluebank",
                         "clientCorrelationId":"8779a8ce-d075-3242-81d2-4d1eba36d911","batchId":null,"X-Registering-Institution-ID":null,
                         "isRtpRequest":false,"specialTermination":false,"initiator":"PAYER","initiatorType":"CONSUMER","scenario":"TRANSFER",
                         "currency":"USD","customData":"null","amount":{"amount":100.1,"currency":"USD"},
                         "channelRequest (text)":{"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"27710101999","fspId":"purplebank"}},
                           "payee":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"27710102999","fspId":"bluebank"}},
                           "amount":{"amount":"100.10","currency":"USD"},
                           "transactionType":{"scenario":"TRANSFER","initiator":"PAYER","initiatorType":"CONSUMER"}}}"""));
    }

    @Test
    void aRefusedTransferCompletesTheStepWithTheReason() {
        ZEEBE.failStarts(Status.Code.NOT_FOUND);

        assertThat(with(VOUCHER, completed(ZEEBE.run("call-transfer-API", VOUCHER, 3, 2251799813685302L))))
                .isEqualTo(with(VOUCHER, Map.of("transferStarted", false, "transferFailureReason",
                        "The payer's bank refused the voucher transfer (HTTP 412): {\"error\":\"The payment workflow isn't deployed\"}")));
        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand", "newCompleteCommand");
    }

    @Test
    void anUnclearTransferStopsForAPersonAndIsNotStartedAgain() {
        ZEEBE.failStarts(Status.Code.DEADLINE_EXCEEDED);

        assertStopsForAPerson("the payer's bank answered HTTP 504: {\"error\":\"Zeebe didn't answer in time; the outcome is unknown\"}");
        assertStopsForAPerson("another run of this job is starting it");
        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand", "newFailCommand", "newFailCommand");
    }

    private static void assertStopsForAPerson(String why) {
        Outcome outcome = ZEEBE.run("call-transfer-API", VOUCHER, 3, 2251799813685303L);

        assertThat(outcome.completed()).isNull();
        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).startsWith("The voucher transfer's outcome is unknown (" + why)
                .contains("look up the transfer with X-CorrelationID d8a8d2c2-7dc6-3a1c-a983-f09ee20c8903 in operations");
    }

    /** The workflow's variables after the step. A step may return all of them or only what it changed. */
    private static Map<String, Object> after(String jobType, Map<String, Object> variables) {
        return with(variables, completed(ZEEBE.run(jobType, variables)));
    }

    private static Map<String, Object> completed(Outcome outcome) {
        assertThat(outcome.completed()).as(outcome.toString()).isNotNull();
        return outcome.completed();
    }

    private static void assertTriedAgain(Outcome outcome) {
        assertThat(outcome.completed()).isNull();
        assertThat(outcome.retriesLeft()).isEqualTo(2);
    }

    private static Map<String, Object> with(Map<String, Object> variables, Map<String, Object> more) {
        Map<String, Object> all = new HashMap<>(variables);
        all.putAll(more);
        return all;
    }
}
