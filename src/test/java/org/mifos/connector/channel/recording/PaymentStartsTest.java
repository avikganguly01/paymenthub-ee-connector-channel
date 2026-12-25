package org.mifos.connector.channel.recording;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import io.grpc.Status;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class PaymentStartsTest extends ChannelRecording {

    private static final String TRANSFER = """
            {"clientRefId":"r-1","payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"27710101999"}},
             "payee":{"partyIdInfo":{"partyIdType":"ACCOUNT_ID","partyIdentifier":"24450523"}},"amount":{"amount":"100.10","currency":"USD"}}""";
    private static final String COLLECTION = """
            {"payer":[{"key":"MSISDN","value":"27710101999"},{"key":"ACCOUNTID","value":"24450523"}],
             "amount":{"amount":"100.10","currency":"USD"}}""";
    private static final String GSMA_TRANSACTION = """
            {"requestingOrganisationTransactionReference":"r-1","subType":"inbound","type":"transfer","amount":"100.10","currency":"USD",
             "descriptionText":"rent","requestDate":"2026-12-24","customData":[{"key":"fee","value":10.5},{"key":"shop","value":"a"}],
             "payer":[{"partyIdType":"MSISDN","partyIdIdentifier":"27710101999"}],
             "payee":[{"partyIdType":"ACCOUNT_ID","partyIdIdentifier":"24450523"}]}""";
    private static final Map<String, String> BODIES = Map.of("/channel/transfer", TRANSFER, "/channel/collection", COLLECTION,
            "/channel/transactionRequest", TRANSFER, "/channel/partyRegistration",
            "{\"accountId\":\"24450523\",\"idType\":\"MSISDN\",\"idValue\":\"27710101999\"}", "/channel/gsma/transaction",
            GSMA_TRANSACTION);

    // POST /channel/transfer

    @ParameterizedTest
    @CsvSource({ "redbank, minimal_mock_fund_transfer-redbank, bluebank, bluebank, b-1, ministry",
            "purplebank, PayerFundTransfer-purplebank, , greenbank, ," })
    void aTransferStartsTheTenantsOwnWorkflowOrTheDefault(String tenant, String process, String payeeBank, String destination, String batch,
            String institution) {
        Answer answer = post("/channel/transfer", TRANSFER, "Platform-TenantId", tenant, "X-CorrelationID", "c-" + tenant, "X-PayeeDFSP-ID",
                payeeBank, "X-BatchID", batch, "X-Registering-Institution-ID", institution);

        assertStarted(answer, process, """
                {"tenantId":"%1$s","initiatorFspId":"%1$s","destinationFspId":"%2$s","clientCorrelationId":"c-%1$s",
                 "batchId":%3$s,"X-Registering-Institution-ID":%4$s,"isRtpRequest":false,"specialTermination":false,
                 "initiator":"PAYER","initiatorType":"CONSUMER","scenario":"TRANSFER","currency":"USD","customData":"null",
                 "amount":{"amount":100.1,"currency":"USD"},
                 "channelRequest (text)":{"clientRefId":"r-1",
                   "payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"27710101999","fspId":"%1$s"}},
                   "payee":{"partyIdInfo":{"partyIdType":"ACCOUNT_ID","partyIdentifier":"24450523","fspId":"%2$s"}},
                   "amount":{"amount":"100.10","currency":"USD"},
                   "transactionType":{"scenario":"TRANSFER","initiator":"PAYER","initiatorType":"CONSUMER"}}}""".formatted(tenant,
                destination, quoted(batch), quoted(institution)));
    }

    @ParameterizedTest
    @CsvSource({ "100.10, 100.1", "0.30, 0.3", "1000000.00, 1000000.0" })
    void anAmountIsANumberInTheWorkflowAndStaysAsSentInTheRequest(String sent, double number) {
        post("/channel/transfer", TRANSFER.replace("100.10", sent), "Platform-TenantId", "greenbank");

        Map<String, Object> variables = onlyStart().variables();
        assertThat(variables.get("amount")).isEqualTo(Map.of("amount", number, "currency", "USD"));
        assertThat(variables.get("channelRequest (text)")).extracting("amount").isEqualTo(Map.of("amount", sent, "currency", "USD"));
    }

    @Test
    void today_customDataOfATransferIsJavaTextAndNotJson() {
        post("/channel/transfer", with(TRANSFER, "customData", "[{\"key\":\"a\",\"value\":1.5}]"), "Platform-TenantId", "greenbank");

        assertThat(onlyStart().variables()).containsEntry("customData", "[CustomData(key=a, value=1.5)]");
    }

    @Test
    void today_aTransferWithoutPayeeIsAnsweredAsUnclearAlthoughNothingStarted() {
        assertNotStarted(post("/channel/transfer", TRANSFER.replace("\"payee\"", "\"other\""), "Platform-TenantId", "greenbank"), 500,
                "{\"error\":\"The request failed; its outcome is unknown\"}");
    }

    @OtherSettings
    static class WithASpecialPayerPrefix extends ChannelRecording {

        @ParameterizedTest
        @CsvSource({ "greenbank, 66661, SpecialPayerFundTransfer-greenbank, true",
                "greenbank, 27716666, PayerFundTransfer-greenbank, false", "redbank, 66661, own_transfer-redbank, true" })
        void aMatchingPayerStartsTheSpecialWorkflowUnlessTheTenantHasItsOwn(String tenant, String payer, String process, boolean special) {
            post("/channel/transfer", TRANSFER.replace("27710101999", payer), "Platform-TenantId", tenant);

            Start start = onlyStart();
            assertThat(start.process()).isEqualTo(process);
            assertThat(start.variables()).containsEntry("specialTermination", special);
        }
    }

    // POST /channel/collection

    @ParameterizedTest
    @CsvSource({ "Airtel, airtel", "' ', mpesa" })
    void aCollectionStartsTheWorkflowOfItsPaymentSchemeAndBiller(String header, String scheme) {
        Answer answer = post("/channel/collection", with(COLLECTION, "customData", "[{\"key\":\"a\",\"value\":1.5}]"), "Platform-TenantId",
                "purplebank", "X-CorrelationID", "c-" + scheme, "X-Payment-Scheme", header);

        assertStarted(answer, scheme + "_flow_roster-purplebank", """
                {"tenantId":"purplebank","clientCorrelationId":"c-%1$s","paymentScheme":"%1$s","ams":"roster",
                 "accountId":"24450523","phoneNumber":"27710101999","amount":"100.10","currency":"USD","timer":"PT45S",
                 "initiator":"PAYEE","initiatorType":"BUSINESS","scenario":"MPESA",
                 "isNotificationsSuccessEnabled":false,"isNotificationsFailureEnabled":true,"customData (text)":[{"key":"a","value":1.5}],
                 "mpesaChannelRequest (text)":{"payer":[{"key":"MSISDN","value":"27710101999"},{"key":"ACCOUNTID","value":"24450523"}],
                   "amount":{"amount":"100.10","currency":"USD"},"customData":[{"key":"a","value":1.5}]},
                 "channelRequest (text)":{"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"27710101999"}},
                   "payee":{"partyIdInfo":{"partyIdType":"ACCOUNTID","partyIdentifier":"24450523"}},
                   "amount":{"amount":"100.10","currency":"USD"}}}""".formatted(scheme));
    }

    @Test
    void aCollectionWithoutPaymentSchemeOrCustomDataStartsTheTenantsOwnWorkflow() {
        post("/channel/collection", COLLECTION, "Platform-TenantId", "redbank");

        Start start = onlyStart();
        assertThat(start.process()).isEqualTo("minimal_mock_transfer_request-redbank");
        assertThat(start.variables()).containsEntry("paymentScheme", "mpesa").containsEntry("customData", "");
    }

    @ParameterizedTest
    @CsvSource({ "MSISDN, AccountId, roster, v-2, v-1", "AccountId, MSISDN, roster, v-1, v-2", "MSISDN, foundationalid, paygops, v-2, v-1",
            "accountid, foundationalid, roster, v-1, v-2", "MSISDN, other, paygops, v-2, v-1" })
    void theBillerIsTheFirstInTheSettingsThatFitsAnIdentifier(String first, String second, String biller, String accountId,
            String phoneNumber) {
        assertBiller(first, second, biller, accountId, phoneNumber);
    }

    @Test
    void today_withTheDefaultBillerAPhoneNumberInSecondPlaceBecomesTheAccount() {
        assertBiller("other", "MSISDN", "paygops", "v-2", "v-1");
    }

    private void assertBiller(String first, String second, String biller, String accountId, String phoneNumber) {
        post("/channel/collection", """
                {"payer":[{"key":"%s","value":"v-1"},{"key":"%s","value":"v-2"}],"amount":{"amount":"1","currency":"USD"}}"""
                .formatted(first, second), "Platform-TenantId", "purplebank");

        Start start = onlyStart();
        assertThat(start.process()).isEqualTo("mpesa_flow_" + biller + "-purplebank");
        assertThat(start.variables()).containsEntry("ams", biller).containsEntry("accountId", accountId).containsEntry("phoneNumber",
                phoneNumber);
        // the identifier called MSISDN is the payer, in either place; without one in the first place it is the second
        String payer = first.equals("MSISDN") ? "v-1" : "v-2";
        assertThat(start.variables().get("channelRequest (text)")).extracting("payer.partyIdInfo.partyIdentifier").isEqualTo(payer);
    }

    // POST /channel/transactionRequest

    @Test
    void aTransactionRequestStartsThePayeesWorkflowWithoutATenantVariable() {
        Answer answer = post("/channel/transactionRequest", TRANSFER, "Platform-TenantId", "redbank", "X-CorrelationID", "c-request");

        assertStarted(answer, "payee-transaction-request-redbank", """
                {"clientCorrelationId":"c-request","isRtpRequest":true,"isAuthorisationRequired":false,"authType":"NONE",
                 "initiator":"PAYEE","initiatorType":"CONSUMER","scenario":"TRANSFER",
                 "channelRequest (text)":{"clientRefId":"r-1",
                   "payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"27710101999"}},
                   "payee":{"partyIdInfo":{"partyIdType":"ACCOUNT_ID","partyIdentifier":"24450523"}},
                   "amount":{"amount":"100.10","currency":"USD"},
                   "transactionType":{"scenario":"TRANSFER","initiator":"PAYEE","initiatorType":"CONSUMER"}}}""");
    }

    // POST /channel/partyRegistration

    @Test
    void aPartyRegistrationStartsItsWorkflowAndAnswersNothing() {
        Answer answer = start("/channel/partyRegistration", "redbank");

        assertThat(answer).isEqualTo(new Answer(200, null, ""));
        Start start = onlyStart();
        assertThat(UUID.fromString(start.transactionId())).isNotNull();
        assertThat(start.process()).isEqualTo("party-registration-redbank");
        assertThat(start.variables()).isEqualTo(parse("""
                {"tenantId":"redbank","partyIdType":"MSISDN","partyId":"27710101999","account":"24450523",
                 "channelRequest (text)":{"accountId":"24450523","idType":"MSISDN","idValue":"27710101999"}}"""));
    }

    // POST /channel/gsma/transaction

    @ParameterizedTest
    @CsvSource({ "redbank, redbank", "'', gorilla", ", gorilla" })
    void aGsmaTransactionStartsTheWorkflowOfItsTenantOrOfTheAccountHoldingInstitution(String header, String tenant) {
        Answer answer = start("/channel/gsma/transaction", header, "X-CorrelationID", "c-gsma-" + header);

        assertStarted(answer, "inbound_transfer_paygops-" + tenant, """
                {"tenantId":"%s","accountHoldingInstitutionId":"gorilla","clientCorrelationId":"c-gsma-%s",
                 "X-CallbackURL":"http://caller/done","timer":"PT45S","fee":10.5,"shop":"a",
                 "customData (text)":[{"key":"fee","value":10.5},{"key":"shop","value":"a"}],
                 "channelRequest (text)":%s}""".formatted(tenant, header, GSMA_TRANSACTION));
    }

    @Test
    void today_aGsmaTransactionOfAnUnknownTenantStartsAWorkflow() {
        assertThat(start("/channel/gsma/transaction", "nobank").status()).isEqualTo(200);
        assertThat(onlyStart().process()).isEqualTo("inbound_transfer_paygops-nobank");
    }

    // Failures of all five

    @ParameterizedTest
    @ValueSource(strings = { "/channel/transfer", "/channel/collection", "/channel/transactionRequest", "/channel/partyRegistration" })
    void anUnknownTenantIsRefused(String path) {
        assertNotStarted(start(path, "nobank"), 400, "{\"error\":\"Missing or unknown Platform-TenantId\"}");
    }

    @ParameterizedTest
    @ValueSource(strings = { "/channel/transfer", "/channel/collection", "/channel/transactionRequest", "/channel/partyRegistration",
            "/channel/gsma/transaction" })
    void brokenJsonIsRefused(String path) {
        assertNotStarted(send(path, "greenbank", "{\"payer\":"), 400,
                "{\"responseCode\":\"01\",\"responseDescription\":\"The request body isn't valid JSON for this API\"}");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            /channel/transfer           | payer     | payer --- must not be null
            /channel/transfer           | amount    | amount --- must not be null
            /channel/collection         | payer     | invalid request: JSONException
            /channel/collection         | amount    | invalid request: JSONException
            /channel/transactionRequest | payer     | payer --- must not be null
            /channel/transactionRequest | amount    | amount --- must not be null
            /channel/partyRegistration  | accountId | accountId --- must not be empty
            /channel/partyRegistration  | idType    | idType --- must not be null
            /channel/partyRegistration  | idValue   | idValue --- must not be empty
            """)
    void aMissingFieldIsRefused(String path, String field, String violation) {
        assertNotStarted(send(path, "greenbank", bodyWithout(path, field)), 400, "{\"violations\":[\"" + violation + "\"]}");
    }

    @Test
    void today_aGsmaTransactionWithoutCustomDataIsAnsweredAsUnclearAlthoughNothingStarted() {
        assertNotStarted(send("/channel/gsma/transaction", "greenbank", bodyWithout("/channel/gsma/transaction", "customData")), 500,
                "{\"error\":\"The request failed; its outcome is unknown\"}");
    }

    @ParameterizedTest
    @CsvSource({ "/channel/transactionRequest, payee", "/channel/gsma/transaction, payee", "/channel/gsma/transaction, payer",
            "/channel/gsma/transaction, amount" })
    void today_aMissingPartyOrAmountStartsAWorkflow(String path, String field) {
        Answer answer = send(path, "greenbank", bodyWithout(path, field));

        Start start = onlyStart();
        assertThat(answer).isEqualTo(json(200, "{\"transactionId\":\"" + start.transactionId() + "\"}"));
        assertThat(start.variables().get("channelRequest (text)")).asInstanceOf(InstanceOfAssertFactories.MAP).doesNotContainKey(field);
    }

    @Test
    void anAmountThatIsNoNumberIsRefusedForATransfer() {
        assertNotStarted(send("/channel/transfer", "greenbank", TRANSFER.replace("100.10", "abc")), 400,
                "{\"violations\":[\"invalid request: NumberFormatException\"]}");
    }

    @ParameterizedTest
    @ValueSource(strings = { "/channel/collection", "/channel/transactionRequest", "/channel/gsma/transaction" })
    void today_anAmountThatIsNoNumberStartsAWorkflow(String path) {
        Answer answer = send(path, "greenbank", BODIES.get(path).replace("100.10", "abc"));

        Start start = onlyStart();
        assertThat(answer).isEqualTo(json(200, "{\"transactionId\":\"" + start.transactionId() + "\"}"));
        assertThat(start.variables().get("channelRequest (text)").toString()).contains("amount=abc");
    }

    private static Stream<Arguments> zeebeErrors() {
        return BODIES.keySet().stream()
                .flatMap(path -> Stream.of(arguments(path, Status.Code.NOT_FOUND, 412, "The payment workflow isn't deployed"),
                        arguments(path, Status.Code.INVALID_ARGUMENT, 400, "Zeebe refused the request"),
                        arguments(path, Status.Code.UNAVAILABLE, 503, "Zeebe is unavailable; the outcome is unknown"),
                        arguments(path, Status.Code.RESOURCE_EXHAUSTED, 503, "Zeebe is unavailable; the outcome is unknown"),
                        arguments(path, Status.Code.DEADLINE_EXCEEDED, 504, "Zeebe didn't answer in time; the outcome is unknown")));
    }

    @ParameterizedTest
    @MethodSource("zeebeErrors")
    void aZeebeErrorIsAnsweredByItsCodeAfterOneAttempt(String path, Status.Code code, int status, String error) {
        ZEEBE.failStarts(code);

        assertNotStarted(start(path, "greenbank"), status, "{\"error\":\"" + error + "\"}");
        assertThat(zeebeCalls()).containsExactly("newCreateInstanceCommand");
    }

    // The same X-CorrelationID again. No other test reads redis.idempotency.apiList as shipped.

    @ParameterizedTest
    @ValueSource(strings = { "/channel/transfer", "/channel/collection", "/channel/transactionRequest", "/channel/gsma/transaction" })
    void aRepeatGetsTheFirstAnswerAndStartsNothing(String path) {
        Answer first = start(path, "greenbank", "X-CorrelationID", "c-repeat");

        assertThat(start(path, "greenbank", "X-CorrelationID", "c-repeat"))
                .isEqualTo(new Answer(200, "application/json;charset=ISO-8859-1", first.body()));
        assertThat(first).isEqualTo(json(200, "{\"transactionId\":\"" + onlyStart().transactionId() + "\"}"));
    }

    private Answer start(String path, String tenant, String... headers) {
        return send(path, tenant, BODIES.get(path), headers);
    }

    private Answer send(String path, String tenant, String body, String... headers) {
        return post(path, body, and(headers, "Platform-TenantId", tenant, "amsName", "paygops", "accountHoldingInstitutionId", "gorilla",
                "X-CallbackURL", "http://caller/done"));
    }

    private static String bodyWithout(String path, String field) {
        return BODIES.get(path).replaceFirst("\"" + field + "\"", "\"other\"");
    }

    private static String with(String body, String field, String value) {
        return body.replaceFirst("\\{", "{\"" + field + "\":" + value + ",");
    }

    private static String[] and(String[] headers, String... more) {
        return Stream.of(headers, more).flatMap(Stream::of).toArray(String[]::new);
    }

    private void assertStarted(Answer answer, String process, String variables) {
        Start start = onlyStart();
        assertThat(answer).isEqualTo(json(200, "{\"transactionId\":\"" + start.transactionId() + "\"}"));
        assertThat(start.process()).isEqualTo(process);
        assertThat(start.variables()).isEqualTo(parse(variables));
    }

    private void assertNotStarted(Answer answer, int status, String body) {
        assertThat(answer).isEqualTo(json(status, body));
        assertThat(ZEEBE.started()).isEmpty();
    }
}
