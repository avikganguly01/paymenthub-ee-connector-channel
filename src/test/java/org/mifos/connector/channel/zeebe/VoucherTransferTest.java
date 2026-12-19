package org.mifos.connector.channel.zeebe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.type.IdentifierType;
import org.mifos.connector.exceptionmapper.RouteFailedException;

/** PHEE-578: the transfer that pays a redeemed voucher (call-transfer-API). */
class VoucherTransferTest {

    /** What vouchers' redeem workflow holds after the account lookup: the payer is an account, the payee a phone. */
    private static Map<String, Object> afterLookup() {
        Map<String, Object> variables = new HashMap<>();
        variables.put("initiatorFspId", "greenbank");
        variables.put("partyLookupFspId", "bluebank");
        variables.put("payerIdentifierType", "ACCOUNT_ID");
        variables.put("payerIdentifier", "000000001");
        variables.put("payeePartyIdType", "MSISDN");
        variables.put("payeePartyId", "254700000002");
        variables.put("amount", "100");
        variables.put("currency", "USD");
        return variables;
    }

    @Test
    void startsAtThePayersBankNotThePayees() {
        assertThat(VoucherTransfer.payerTenant(afterLookup())).isEqualTo("greenbank");
        assertThat(VoucherTransfer.payeeBank(afterLookup())).isEqualTo("bluebank");
    }

    @Test
    void thePayeeKeepsItsOwnIdentifierType() {
        TransactionChannelRequestDTO request = VoucherTransfer.request(afterLookup());
        assertThat(request.getPayer().getPartyIdInfo().getPartyIdType()).isEqualTo(IdentifierType.ACCOUNT_ID);
        assertThat(request.getPayee().getPartyIdInfo().getPartyIdType()).isEqualTo(IdentifierType.MSISDN);
        assertThat(request.getPayee().getPartyIdInfo().getPartyIdentifier()).isEqualTo("254700000002");
        assertThat(request.getAmount().getAmount()).isEqualTo("100");
        assertThat(request.getAmount().getCurrency()).isEqualTo("USD");
    }

    @Test
    void noPayerTenantIsAnErrorThatNamesIt() {
        Map<String, Object> variables = afterLookup();
        variables.remove("initiatorFspId");
        assertThatThrownBy(() -> VoucherTransfer.payerTenant(variables)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("initiatorFspId");
    }

    @Test
    void aPayeeTypeNoTransferCanUseIsAnError() {
        Map<String, Object> variables = afterLookup();
        variables.put("payeePartyIdType", "VOUCHER");
        assertThatThrownBy(() -> VoucherTransfer.request(variables)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("payeePartyIdType VOUCHER");
    }

    @Test
    void noPayeeBankLeavesTheDefaultDestination() {
        Map<String, Object> variables = afterLookup();
        variables.remove("partyLookupFspId");
        assertThat(VoucherTransfer.payeeBank(variables)).isNull();
    }

    @Test
    void aRefusedTransferSaysWhy() {
        String reason = VoucherTransferJob.transferRefusal(new RouteFailedException(400, "{\"error\":\"Unknown tenant\"}"));
        assertThat(reason).isEqualTo("The payer's bank refused the voucher transfer (HTTP 400): {\"error\":\"Unknown tenant\"}");
    }

    /** The same account number is used at more than one bank: one at another bank isn't paid (PHEE-578). */
    @Test
    void anAccountNumberAtAnotherBankIsRefused() {
        Map<String, Object> variables = afterLookup();
        variables.put("payeePartyIdType", "ACCOUNT_ID");
        variables.put("payeePartyId", "000000001");
        assertThatThrownBy(() -> VoucherTransfer.request(variables)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("account number at bluebank");
    }

    @Test
    void anAccountNumberAtThePayersBankIsSent() {
        Map<String, Object> variables = afterLookup();
        variables.put("payeePartyIdType", "ACCOUNT_ID");
        variables.put("partyLookupFspId", "greenbank");
        assertThat(VoucherTransfer.request(variables).getPayee().getPartyIdInfo().getPartyIdType()).isEqualTo(IdentifierType.ACCOUNT_ID);
    }

    /** Fail closed: an account number whose bank the lookup didn't name isn't paid either (PHEE-578). */
    @Test
    void anAccountNumberWithNoPayeeBankIsRefused() {
        Map<String, Object> variables = afterLookup();
        variables.put("payeePartyIdType", "ACCOUNT_ID");
        variables.put("payeePartyId", "000000001");
        variables.remove("partyLookupFspId");
        assertThatThrownBy(() -> VoucherTransfer.request(variables)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("didn't name its bank");

        variables.put("partyLookupFspId", " ");
        assertThatThrownBy(() -> VoucherTransfer.request(variables)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("didn't name its bank");
    }
}
