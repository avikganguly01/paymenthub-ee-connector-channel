package org.mifos.connector.channel.zeebe;

import java.util.Map;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.MoneyData;
import org.mifos.connector.common.mojaloop.dto.Party;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.type.IdentifierType;

/**
 * The transfer that pays a redeemed voucher ({@code call-transfer-API} in vouchers' {@code redeem_and_pay_voucher}
 * workflow), built from the workflow's variables (PHEE-578).
 *
 * <ul>
 * <li>It starts at the payer's bank, {@code initiatorFspId} (vouchers' {@code payer.tenant}). It started at the payee's
 * bank ({@code partyLookupFspId}).</li>
 * <li>The payee's bank, from the account lookup, goes in {@code X-PayeeDFSP-ID}.</li>
 * <li>The payee's identifier type is the looked-up {@code payeePartyIdType}. It was the payer's
 * ({@code payerIdentifierType}).</li>
 * </ul>
 */
final class VoucherTransfer {

    static final String PAYER_TENANT = "initiatorFspId";
    static final String PAYEE_BANK = "partyLookupFspId";

    private VoucherTransfer() {}

    /** The payer's bank, where the transfer starts. */
    static String payerTenant(Map<String, Object> variables) {
        return required(variables, PAYER_TENANT);
    }

    /** The payee's bank, from the account lookup; null when the lookup named none. */
    static String payeeBank(Map<String, Object> variables) {
        Object bank = variables.get(PAYEE_BANK);
        return bank == null || bank.toString().isBlank() ? null : bank.toString();
    }

    static TransactionChannelRequestDTO request(Map<String, Object> variables) {
        refuseUnroutable(variables);
        PartyIdInfo payer = new PartyIdInfo(identifierType(variables, "payerIdentifierType"), required(variables, "payerIdentifier"));
        PartyIdInfo payee = new PartyIdInfo(identifierType(variables, "payeePartyIdType"), required(variables, "payeePartyId"));
        Party payerParty = new Party();
        payerParty.setPartyIdInfo(payer);
        Party payeeParty = new Party();
        payeeParty.setPartyIdInfo(payee);
        MoneyData amount = new MoneyData();
        amount.setAmount(required(variables, "amount"));
        amount.setCurrency(required(variables, "currency"));

        TransactionChannelRequestDTO request = new TransactionChannelRequestDTO();
        request.setPayer(payerParty);
        request.setPayee(payeeParty);
        request.setAmount(amount);
        return request;
    }

    /**
     * An account number names an account only together with its bank, and the same number is used at more than one
     * bank. Payment Hub can't send it to another bank yet: the payer flow tries it on-us at the payer's bank first,
     * where the same number may be another customer's account, and the switch's party lookup doesn't name the payee's
     * bank. So a payee addressed by account number is paid only when the lookup found it at the payer's own bank; one
     * at another bank, or at a bank the lookup didn't name, is refused rather than paid to the wrong customer
     * (PHEE-578).
     */
    static void refuseUnroutable(Map<String, Object> variables) {
        if (!"ACCOUNT_ID".equals(String.valueOf(variables.get("payeePartyIdType")))) {
            return;
        }
        String payeeBank = payeeBank(variables);
        if (payeeBank == null) {
            throw new IllegalStateException("The payee is an account number, and the account lookup didn't name its bank; "
                    + "an account number is paid only at the payer's own bank, so it isn't paid");
        }
        if (!payeeBank.equals(variables.get(PAYER_TENANT))) {
            throw new IllegalStateException("The payee is an account number at " + payeeBank + ", another bank than the payer's; "
                    + "Payment Hub can't route an account number to another bank, so it isn't paid");
        }
    }

    private static IdentifierType identifierType(Map<String, Object> variables, String name) {
        String type = required(variables, name);
        try {
            return IdentifierType.valueOf(type);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(name + " " + type + " isn't an identifier type a transfer can be sent to", e);
        }
    }

    private static String required(Map<String, Object> variables, String name) {
        Object value = variables.get(name);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalStateException("The voucher transfer has no " + name);
        }
        return value.toString();
    }
}
