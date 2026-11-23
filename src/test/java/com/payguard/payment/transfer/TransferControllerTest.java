package com.payguard.payment.transfer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.UUID;

import com.payguard.payment.common.error.AccountNotFoundException;
import com.payguard.payment.common.error.GlobalExceptionHandler;
import com.payguard.payment.common.error.IdempotencyConflictException;
import com.payguard.payment.common.error.InsufficientFundsException;
import com.payguard.payment.common.error.SelfTransferException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * Web-layer contract test. Uses MockMvc's standalone setup, so it needs no Spring context, no database and
 * no Boot test-slice annotations.
 */
@ExtendWith(MockitoExtension.class)
class TransferControllerTest {

    private static final UUID FROM_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private static final UUID TO_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final UUID TRANSFER_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
    private static final String KEY = "6f1c2c0e-8f55-4a52-9d5e-6c7a2d3f0b11";

    private static final String VALID_BODY = """
            {"fromAccountId":"11111111-1111-1111-1111-111111111111",
             "toAccountId":"22222222-2222-2222-2222-222222222222",
             "amount":5000,
             "currency":"INR"}
            """;

    @Mock
    private TransferService transferService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new TransferController(transferService))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void returns201ForNewTransfer() throws Exception {
        when(transferService.execute(eq(KEY), any(TransferRequest.class)))
                .thenReturn(new TransferService.Result(response(), false));

        mockMvc.perform(transfer(VALID_BODY, KEY))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.transferId").value(TRANSFER_ID.toString()))
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.fromBalanceAfter").value(5000))
                .andExpect(jsonPath("$.toBalanceAfter").value(7000));
    }

    @Test
    void returns200ForReplayedTransfer() throws Exception {
        when(transferService.execute(eq(KEY), any(TransferRequest.class)))
                .thenReturn(new TransferService.Result(response(), true));

        mockMvc.perform(transfer(VALID_BODY, KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.transferId").value(TRANSFER_ID.toString()));
    }

    @Test
    void returns400WhenIdempotencyKeyHeaderIsMissing() throws Exception {
        mockMvc.perform(post("/api/v1/transfers")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));

        verifyNoInteractions(transferService);
    }

    @Test
    void returns400WhenIdempotencyKeyHeaderIsBlank() throws Exception {
        mockMvc.perform(transfer(VALID_BODY, "   "))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));

        verifyNoInteractions(transferService);
    }

    @Test
    void returns400ForNonPositiveAmount() throws Exception {
        String body = VALID_BODY.replace("5000", "-5");

        mockMvc.perform(transfer(body, KEY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.details").isNotEmpty());

        verifyNoInteractions(transferService);
    }

    @Test
    void returns400ForBadCurrencyFormat() throws Exception {
        String body = VALID_BODY.replace("INR", "inr");

        mockMvc.perform(transfer(body, KEY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));

        verifyNoInteractions(transferService);
    }

    @Test
    void returns400ForMalformedJson() throws Exception {
        mockMvc.perform(transfer("{ not json", KEY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MALFORMED_REQUEST"));

        verifyNoInteractions(transferService);
    }

    @Test
    void returns404ForUnknownAccount() throws Exception {
        when(transferService.execute(eq(KEY), any(TransferRequest.class)))
                .thenThrow(new AccountNotFoundException(TO_ID));

        mockMvc.perform(transfer(VALID_BODY, KEY))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("ACCOUNT_NOT_FOUND"));
    }

    @Test
    void returns409WhenKeyIsReusedWithDifferentPayload() throws Exception {
        when(transferService.execute(eq(KEY), any(TransferRequest.class)))
                .thenThrow(IdempotencyConflictException.keyReuse(KEY));

        mockMvc.perform(transfer(VALID_BODY, KEY))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_REUSED"));
    }

    @Test
    void returns409WhenRequestIsStillInFlight() throws Exception {
        when(transferService.execute(eq(KEY), any(TransferRequest.class)))
                .thenThrow(IdempotencyConflictException.requestInFlight(KEY));

        mockMvc.perform(transfer(VALID_BODY, KEY))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("REQUEST_IN_PROGRESS"));
    }

    @Test
    void returns422ForInsufficientFunds() throws Exception {
        when(transferService.execute(eq(KEY), any(TransferRequest.class)))
                .thenThrow(new InsufficientFundsException(FROM_ID, 100, 5000));

        mockMvc.perform(transfer(VALID_BODY, KEY))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.code").value("INSUFFICIENT_FUNDS"));
    }

    @Test
    void returns422ForSelfTransfer() throws Exception {
        when(transferService.execute(eq(KEY), any(TransferRequest.class)))
                .thenThrow(new SelfTransferException(FROM_ID));

        mockMvc.perform(transfer(VALID_BODY, KEY))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.code").value("SELF_TRANSFER"));
    }

    @Test
    void returns500WithoutLeakingDetailsForUnexpectedErrors() throws Exception {
        when(transferService.execute(eq(KEY), any(TransferRequest.class)))
                .thenThrow(new IllegalStateException("connection string with secrets"));

        mockMvc.perform(transfer(VALID_BODY, KEY))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("INTERNAL_ERROR"))
                .andExpect(jsonPath("$.message").value("Internal server error"));
    }

    private static MockHttpServletRequestBuilder transfer(String body, String idempotencyKey) {
        return post("/api/v1/transfers")
                .header("Idempotency-Key", idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .content(body);
    }

    private static TransferResponse response() {
        return new TransferResponse(TRANSFER_ID, "COMPLETED", 5_000, 7_000);
    }
}
