package org.mifos.connector.channel.service;

import static org.mifos.connector.channel.camel.config.CamelProperties.BATCH_ID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.GSMA_CHANNEL_REQUEST;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.IS_RTP_REQUEST;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.NOTE;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.PARTY_ID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.PARTY_ID_TYPE;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.connector.channel.zeebe.ZeebeVariables.TRANSACTION_TYPE;
import static org.mifos.connector.common.mojaloop.type.InitiatorType.CONSUMER;
import static org.mifos.connector.common.mojaloop.type.Scenario.TRANSFER;
import static org.mifos.connector.common.mojaloop.type.TransactionRole.PAYER;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.commons.lang3.StringUtils;
import org.mifos.connector.channel.config.BpmnFlowProperties;
import org.mifos.connector.channel.config.DestinationProperties;
import org.mifos.connector.channel.zeebe.ZeebeProcessStarter;
import org.mifos.connector.common.channel.dto.PhErrorDTO;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.exception.PaymentHubError;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.connector.common.gsma.dto.GsmaParty;
import org.mifos.connector.common.gsma.dto.RequestStateDTO;
import org.mifos.connector.common.mojaloop.dto.FspMoneyData;
import org.mifos.connector.common.mojaloop.dto.MoneyData;
import org.mifos.connector.common.mojaloop.dto.Party;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.dto.TransactionType;
import org.mifos.connector.common.mojaloop.type.IdentifierType;
import org.springframework.stereotype.Service;

/** Starts a GSMA transfer or deposit ({@code /channel/gsma/transfer} and {@code /channel/gsma/deposit}). */
@Service
public class GsmaPaymentService {

    private static final String FLOW = "gsma-base-transaction";

    private final TenantFlows tenants;
    private final BpmnFlowProperties bpmnFlows;
    private final String payeeDfspId;
    private final ObjectMapper objectMapper;
    private final ZeebeProcessStarter zeebeProcessStarter;

    public GsmaPaymentService(TenantFlows tenants, BpmnFlowProperties bpmnFlows, DestinationProperties destination,
            ObjectMapper objectMapper, ZeebeProcessStarter zeebeProcessStarter) {
        this.tenants = tenants;
        this.bpmnFlows = bpmnFlows;
        this.payeeDfspId = destination.dfspid();
        this.objectMapper = objectMapper;
        this.zeebeProcessStarter = zeebeProcessStarter;
    }

    /** Refuses with a PhErrorDTO, or returns null when the request is fine. A transfer is checked, a deposit isn't. */
    public PhErrorDTO check(GSMATransaction request) {
        String missing = missingField(request);
        if (missing != null) {
            return new PhErrorDTO.PhErrorDTOBuilder(PaymentHubError.MandatoryValueNotSupplied)
                    .developerMessage("Make sure all mandatory fields are provided, check the API spec for more info.")
                    .defaultUserMessage(missing).build();
        }

        double amount;
        try {
            amount = Double.parseDouble(request.getAmount());
        } catch (NumberFormatException e) {
            return invalidAmount(PaymentHubError.FormatError);
        }
        if (amount <= 0) {
            return invalidAmount(PaymentHubError.NegativeValue);
        }
        GsmaParty debit = request.getDebitParty()[0];
        GsmaParty credit = request.getCreditParty()[0];
        if (debit.getKey().equals(credit.getKey()) && debit.getValue().equals(credit.getValue())) {
            return new PhErrorDTO.PhErrorDTOBuilder(PaymentHubError.SamePartiesError)
                    .developerMessage("Credit and Debit MSISDNs can't be same")
                    .defaultUserMessage(PaymentHubError.SamePartiesError.getErrorDescription()).build();
        }
        return null;
    }

    /** Starts the payer's workflow and returns its transaction ID. */
    public String startTransfer(String tenant, String correlationId, String batchId, GSMATransaction request)
            throws JsonProcessingException {
        TransactionChannelRequestDTO channelRequest = channelRequest(request);
        TransactionType transactionType = new TransactionType();
        transactionType.setInitiator(PAYER);
        transactionType.setInitiatorType(CONSUMER);
        transactionType.setScenario(TRANSFER);
        channelRequest.setTransactionType(transactionType);

        Map<String, Object> variables = new HashMap<>();
        variables.put(IS_RTP_REQUEST, false);
        variables.put(TRANSACTION_TYPE, "transfer");
        variables.put(BATCH_ID, batchId);
        variables.put("initiator", transactionType.getInitiator().name());
        variables.put("initiatorType", transactionType.getInitiatorType().name());
        variables.put("scenario", transactionType.getScenario().name());
        variables.put("amount", new FspMoneyData(channelRequest.getAmount().getAmountDecimal(), channelRequest.getAmount().getCurrency()));
        variables.put("processType", "api");
        variables.put("payeeTenantId", payeeDfspId);
        variables.put("clientCorrelationId", correlationId);
        variables.put(TENANT_ID, tenant);
        PartyIdInfo payee = channelRequest.getPayee().getPartyIdInfo();
        variables.put(PARTY_ID_TYPE, payee.getPartyIdType());
        variables.put(PARTY_ID, payee.getPartyIdentifier());
        variables.put(GSMA_CHANNEL_REQUEST, objectMapper.writeValueAsString(request));
        variables.put(NOTE, request.getDescriptionText());

        return start(tenant, bpmnFlows.gsmaBaseTransaction(), channelRequest, variables);
    }

    /** Starts the payee's remittance workflow. The request is not checked. */
    public RequestStateDTO startDeposit(String tenant, String correlationId, GSMATransaction request) throws JsonProcessingException {
        TransactionChannelRequestDTO channelRequest = channelRequest(request);
        Map<String, Object> variables = new HashMap<>();
        variables.put(TENANT_ID, tenant);
        variables.put(GSMA_CHANNEL_REQUEST, objectMapper.writeValueAsString(request));
        variables.put(NOTE, request.getDescriptionText());
        if (StringUtils.isNotBlank(correlationId)) {
            variables.put("clientCorrelationId", correlationId);
        }

        RequestStateDTO response = new RequestStateDTO();
        response.setServerCorrelationId(start(tenant, bpmnFlows.internationalRemittancePayee(), channelRequest, variables));
        response.setStatus("pending");
        response.setNotificationMethod("polling");
        response.setObjectReference("");
        response.setPollLimit("");
        return response;
    }

    /** The tenant's own GSMA workflow, if it has one, is used for both kinds. */
    private String start(String tenant, String defaultFlow, TransactionChannelRequestDTO channelRequest, Map<String, Object> variables)
            throws JsonProcessingException {
        String bpmn = tenants.flow(tenant, FLOW).orElse(defaultFlow).replace("{dfspid}", tenant);
        return zeebeProcessStarter.startZeebeWorkflow(bpmn, objectMapper.writeValueAsString(channelRequest), variables);
    }

    private static TransactionChannelRequestDTO channelRequest(GSMATransaction request) {
        TransactionChannelRequestDTO channelRequest = new TransactionChannelRequestDTO();
        channelRequest.setPayer(party(request.getDebitParty()));
        channelRequest.setPayee(party(request.getCreditParty()));
        MoneyData amount = new MoneyData();
        // a request without an amount starts nothing
        amount.setAmount(Objects.requireNonNull(request.getAmount()));
        amount.setCurrency(request.getCurrency());
        channelRequest.setAmount(amount);
        return channelRequest;
    }

    private static Party party(GsmaParty[] parties) {
        IdentifierType type = switch (parties[0].getKey()) {
            case "accountid" -> IdentifierType.ACCOUNT_ID;
            case "identityalias" -> IdentifierType.ALIAS;
            case "iban" -> IdentifierType.IBAN;
            case "emailaddress" -> IdentifierType.EMAIL;
            default -> IdentifierType.MSISDN;
        };
        return new Party(new PartyIdInfo(type, parties[0].getValue()));
    }

    private static String missingField(GSMATransaction request) {
        if (request.getAmount().isEmpty()) {
            return "Amount can't be empty";
        }
        if (request.getCreditParty().length == 0) {
            return "Credit party can't pe empty";
        }
        if (request.getDebitParty().length == 0) {
            return "Debit party can't be empty";
        }
        if (request.getCurrency().isEmpty()) {
            return "Currency can't be empty";
        }
        return null;
    }

    private static PhErrorDTO invalidAmount(PaymentHubError error) {
        return new PhErrorDTO.PhErrorDTOBuilder(error).developerMessage("Amount field supports decimal values, with non negative value.")
                .defaultUserMessage("Invalid amount format.").build();
    }
}
