package org.mifos.connector.channel.recording;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Status;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class GsmaPathsTest extends ChannelRecording {

    private static final String TRANSFER = "/channel/gsma/transfer";
    private static final String DEPOSIT = "/channel/gsma/deposit";
    private static final String BODY = """
            {"amount":"100.10","currency":"USD","type":"transfer","subType":"p2p","descriptionText":"rent",
             "requestDate":"2026-12-24T10:00:00Z","debitParty":[{"key":"msisdn","value":"27710101999"}],
             "creditParty":[{"key":"accountid","value":"24450523"}]}""";

    @ParameterizedTest
    @CsvSource({ "c-gsma, b-1", "," })
    void aTransferStartsTheBaseTransaction(String correlationId, String batchId) {
        Answer answer = post(TRANSFER, BODY, "Platform-TenantId", "greenbank", "X-CorrelationID", correlationId, "X-BatchID", batchId);

        Start start = onlyStart();
        assertThat(answer).isEqualTo(json(200, "{\"transactionId\":\"" + start.transactionId() + "\"}"));
        assertThat(start.process()).isEqualTo("gsma_base_transaction-greenbank");
        assertThat(start.variables()).isEqualTo(parse("""
                {"tenantId":"greenbank","payeeTenantId":"greenbank","clientCorrelationId":%s,"batchId":%s,"note":"rent",
                 "transactionType":"transfer","processType":"api","isRtpRequest":false,"partyIdType":"ACCOUNT_ID","partyId":"24450523",
                 "initiator":"PAYER","initiatorType":"CONSUMER","scenario":"TRANSFER","amount":{"amount":100.1,"currency":"USD"},
                 "gsmaChannelRequest (text)":%s,
                 "channelRequest (text)":{"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"27710101999"}},
                   "payee":{"partyIdInfo":{"partyIdType":"ACCOUNT_ID","partyIdentifier":"24450523"}},
                   "amount":{"amount":"100.10","currency":"USD"},
                   "transactionType":{"scenario":"TRANSFER","initiator":"PAYER","initiatorType":"CONSUMER"}}}"""
                .formatted(quoted(correlationId), quoted(batchId), BODY)));
    }

    @Test
    void aDepositStartsTheRemittanceAndIsPending() {
        assertDepositStarted(post(DEPOSIT, BODY, "Platform-TenantId", "greenbank", "X-CorrelationID", null));
    }

    @ParameterizedTest
    @CsvSource({ "msisdn, MSISDN", "accountid, ACCOUNT_ID", "identityalias, ALIAS", "iban, IBAN", "emailaddress, EMAIL", "other, MSISDN" })
    void thePartysKeyBecomesItsIdentifierType(String key, String type) {
        send(TRANSFER, "greenbank", BODY.replace("accountid", key));

        Start start = onlyStart();
        assertThat(start.variables()).containsEntry("partyIdType", type);
        assertThat(start.variables().get("channelRequest (text)")).extracting("payee.partyIdInfo.partyIdType").isEqualTo(type);
    }

    @OtherSettings
    static class WithAnOwnWorkflow extends ChannelRecording {

        @ParameterizedTest
        @ValueSource(strings = { TRANSFER, DEPOSIT })
        void bothPathsStartTheTenantsOwnBaseTransaction(String path) {
            post(path, BODY, "Platform-TenantId", "redbank");

            assertThat(onlyStart().process()).isEqualTo("own_gsma-redbank");
        }
    }

    // What a transfer refuses

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            "amount":""      | Amount can't be empty
            "currency":""    | Currency can't be empty
            "debitParty":[]  | Debit party can't be empty
            "creditParty":[] | Credit party can't pe empty
            """)
    void aTransferWithAnEmptyFieldIsRefused(String field, String message) {
        assertNotStarted(send(TRANSFER, "greenbank", bodyWith(field)),
                refusal("Validation", "MandatoryValueNotSupplied",
                        "A mandatory value has not been provided in the header and/or JSON body.",
                        "Make sure all mandatory fields are provided, check the API spec for more info.", message));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            0   | NegativeValue | The amount supplied is negative and this is not allowed for the given service.
            -1  | NegativeValue | The amount supplied is negative and this is not allowed for the given service.
            abc | FormatError   | The specified property contents do not conform to the format required for this Property.
            """)
    void aTransferWhoseAmountIsNoPositiveNumberIsRefused(String amount, String code, String description) {
        assertNotStarted(send(TRANSFER, "greenbank", BODY.replace("100.10", amount)), refusal("Validation", code, description,
                "Amount field supports decimal values, with non negative value.", "Invalid amount format."));
    }

    @Test
    void aTransferBetweenTheSamePartiesIsRefused() {
        assertNotStarted(send(TRANSFER, "greenbank", bodyWith("\"debitParty\":[{\"key\":\"accountid\",\"value\":\"24450523\"}]")),
                refusal("BusinessRule", "SamePartiesError", "The debit and credit parties are the same.",
                        "Credit and Debit MSISDNs can't be same", "The debit and credit parties are the same."));
    }

    // What looks like a mistake

    @ParameterizedTest
    @ValueSource(strings = { "\"amount\":\"\"", "\"amount\":\"0\"", "\"amount\":\"abc\"", "\"currency\":null",
            "\"debitParty\":[{\"key\":\"accountid\",\"value\":\"24450523\"}]" })
    void today_aDepositStartsWithoutACheckOfAmountCurrencyAndParties(String field) {
        Answer answer = send(DEPOSIT, "greenbank", bodyWith(field));

        Start start = onlyStart();
        assertThat(answer).isEqualTo(pending(start.transactionId()));
        Map<?, ?> request = (Map<?, ?>) parse(bodyWith(field));
        request.values().removeIf(Objects::isNull);
        assertThat(start.variables()).containsEntry("gsmaChannelRequest (text)", request);
    }

    @ParameterizedTest
    @ValueSource(strings = { "\"amount\":null", "\"currency\":null", "\"debitParty\":null", "\"creditParty\":null", "\"amount\":\"NaN\"" })
    void today_aTransferThatFailsBeforeItsStartIsAnsweredWithoutABody(String field) {
        assertNotStarted(send(TRANSFER, "greenbank", bodyWith(field)), new Answer(500, null, ""));
    }

    @ParameterizedTest
    @ValueSource(strings = { "\"amount\":null", "\"debitParty\":null", "\"creditParty\":null", "\"debitParty\":[]", "\"creditParty\":[]" })
    void today_aDepositWithoutAFieldIsAnsweredAsUnclearAlthoughNothingStarted(String field) {
        assertNotStarted(send(DEPOSIT, "greenbank", bodyWith(field)),
                json(500, "{\"responseCode\":\"01\",\"responseDescription\":\"The request failed; its outcome is unknown\"}"));
    }

    @ParameterizedTest
    @CsvSource({ TRANSFER + ", gsma_base_transaction-nobank", DEPOSIT + ", international_remittance_payee_process-nobank" })
    void today_anUnknownTenantStartsAWorkflow(String path, String process) {
        assertThat(send(path, "nobank", BODY).status()).isEqualTo(200);
        assertThat(onlyStart().process()).isEqualTo(process);
    }

    // Failures of both

    @ParameterizedTest
    @ValueSource(strings = { TRANSFER, DEPOSIT })
    void aRequestWithoutTenantIsRefused(String path) {
        assertNotStarted(post(path, BODY),
                json(400, "{\"responseCode\":\"01\",\"responseDescription\":\"The request isn't valid for this API\"}"));
    }

    @ParameterizedTest
    @ValueSource(strings = { TRANSFER, DEPOSIT })
    void brokenJsonIsRefused(String path) {
        assertNotStarted(send(path, "greenbank", "{\"amount\":"),
                json(400, "{\"responseCode\":\"01\",\"responseDescription\":\"The request body isn't valid JSON for this API\"}"));
    }

    @ParameterizedTest
    @ValueSource(strings = { TRANSFER, DEPOSIT })
    void aMissingWorkflowIsAnsweredAsSuch(String path) {
        ZEEBE.failStarts(Status.Code.NOT_FOUND);

        assertNotStarted(send(path, "greenbank", BODY),
                json(412, "{\"responseCode\":\"01\",\"responseDescription\":\"Process definition not found\"}"));
        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            INVALID_ARGUMENT  | 400 | Zeebe refused the request
            UNAVAILABLE       | 503 | Zeebe is unavailable; the outcome is unknown
            DEADLINE_EXCEEDED | 504 | Zeebe didn't answer in time; the outcome is unknown
            """)
    void anyOtherZeebeErrorIsAnsweredByItsCode(Status.Code code, int status, String error) {
        for (String path : List.of(TRANSFER, DEPOSIT)) {
            ZEEBE.failStarts(code);

            assertNotStarted(send(path, "greenbank", BODY), json(status, "{\"error\":\"" + error + "\"}"));
        }
        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand", "newCreateInstanceCommand");
    }

    private void assertDepositStarted(Answer answer) {
        Start start = onlyStart();
        assertThat(answer).isEqualTo(pending(start.transactionId()));
        assertThat(start.process()).isEqualTo("international_remittance_payee_process-greenbank");
        assertThat(start.variables()).isEqualTo(parse("""
                {"tenantId":"greenbank","note":"rent","gsmaChannelRequest (text)":%s,
                 "channelRequest (text)":{"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"27710101999"}},
                   "payee":{"partyIdInfo":{"partyIdType":"ACCOUNT_ID","partyIdentifier":"24450523"}},
                   "amount":{"amount":"100.10","currency":"USD"}}}""".formatted(BODY)));
    }

    private void assertNotStarted(Answer answer, Answer expected) {
        assertThat(answer).isEqualTo(expected);
        assertThat(ZEEBE.started()).isEmpty();
    }

    private Answer send(String path, String tenant, String body) {
        return post(path, body, "Platform-TenantId", tenant);
    }

    private static Answer pending(String transactionId) {
        return json(200, """
                {"serverCorrelationId":"%s","status":"pending","notificationMethod":"polling","objectReference":"","pollLimit":""}"""
                .formatted(transactionId));
    }

    private static Answer refusal(String category, String code, String description, String developerMessage, String userMessage) {
        return json(400, """
                {"errorCategory":"%s","errorCode":"%s","errorDescription":"%s","developerMessage":"%s","defaultUserMessage":"%s"}"""
                .formatted(category, code, description, developerMessage, userMessage));
    }

    /** The field again at the end of the body, where it replaces the first one. */
    private static String bodyWith(String field) {
        return BODY.substring(0, BODY.length() - 1) + "," + field + "}";
    }
}
