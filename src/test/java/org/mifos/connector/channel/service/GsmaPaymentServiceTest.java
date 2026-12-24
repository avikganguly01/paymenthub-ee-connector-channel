package org.mifos.connector.channel.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mifos.connector.channel.config.DestinationProperties;
import org.mifos.connector.common.channel.dto.PhErrorDTO;
import org.mifos.connector.common.gsma.dto.GSMATransaction;

class GsmaPaymentServiceTest {

    private static final String REQUEST = """
            {"amount":"1","currency":"USD","debitParty":[{"key":"msisdn","value":"1"}],"creditParty":[{"key":"msisdn","value":"2"}]""";

    private final GsmaPaymentService payments = new GsmaPaymentService(null, null, new DestinationProperties("greenbank"), null, null);

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            "amount":""      | MandatoryValueNotSupplied | Amount can't be empty
            "creditParty":[] | MandatoryValueNotSupplied | Credit party can't pe empty
            "debitParty":[]  | MandatoryValueNotSupplied | Debit party can't be empty
            "currency":""    | MandatoryValueNotSupplied | Currency can't be empty
            "amount":"abc"   | FormatError               | Invalid amount format.
            "amount":"0"     | NegativeValue             | Invalid amount format.
            "amount":"-1"    | NegativeValue             | Invalid amount format.
            "debitParty":[{"key":"msisdn","value":"2"}] | SamePartiesError | The debit and credit parties are the same.
            """)
    void aWrongRequestIsRefused(String field, String code, String message) throws JsonProcessingException {
        PhErrorDTO refusal = payments.check(new ObjectMapper().readValue(REQUEST + "," + field + "}", GSMATransaction.class));

        assertThat(refusal.getErrorCode()).isEqualTo(code);
        assertThat(refusal.getDefaultUserMessage()).isEqualTo(message);
    }
}
