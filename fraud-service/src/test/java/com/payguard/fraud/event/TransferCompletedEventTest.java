package com.payguard.fraud.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class TransferCompletedEventTest {

    private static final String VALID = """
            {"transferId":"3f6c1a2e-9b7d-4c1e-8a55-2d0f6b9e7a10",
             "fromAccountId":"11111111-1111-1111-1111-111111111111",
             "toAccountId":"22222222-2222-2222-2222-222222222222",
             "amount":5000,"currency":"INR",
             "fromBalanceAfter":95000,"toBalanceAfter":105000,
             "occurredAt":"2026-11-28T09:15:30.123456Z"}
            """;

    @Test
    void parsesTheDocumentedContractExample() {
        TransferCompletedEvent event = TransferCompletedEvent.fromJson(VALID);

        assertThat(event.transferId()).isEqualTo(UUID.fromString("3f6c1a2e-9b7d-4c1e-8a55-2d0f6b9e7a10"));
        assertThat(event.fromAccountId()).isEqualTo(UUID.fromString("11111111-1111-1111-1111-111111111111"));
        assertThat(event.amount()).isEqualTo(5_000L);
        assertThat(event.currency()).isEqualTo("INR");
        assertThat(event.fromBalanceAfter()).isEqualTo(95_000L);
        assertThat(event.occurredAt()).isEqualTo(Instant.parse("2026-11-28T09:15:30.123456Z"));
        assertThat(event.balanceBefore()).isEqualTo(100_000L);
    }

    @Test
    void parsesAmountsThatDoNotFitInAnInt() {
        String json = VALID.replace("\"amount\":5000", "\"amount\":9000000000000");

        assertThat(TransferCompletedEvent.fromJson(json).amount()).isEqualTo(9_000_000_000_000L);
    }

    @Test
    void ignoresFieldsAddedByALaterProducerVersion() {
        String json = VALID.replace("\"currency\":\"INR\",", "\"currency\":\"INR\",\"newField\":{\"a\":1},");

        assertThat(TransferCompletedEvent.fromJson(json).currency()).isEqualTo("INR");
    }

    @Test
    void rejectsInvalidJson() {
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson("{ not json"))
                .isInstanceOf(MalformedEventException.class);
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson("[1,2,3]"))
                .isInstanceOf(MalformedEventException.class);
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(""))
                .isInstanceOf(MalformedEventException.class);
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(null))
                .isInstanceOf(MalformedEventException.class);
    }

    @Test
    void rejectsMissingOrWronglyTypedFields() {
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(VALID.replace("\"currency\":\"INR\",", "")))
                .isInstanceOf(MalformedEventException.class);
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(VALID.replace("\"amount\":5000", "\"amount\":\"5000\"")))
                .isInstanceOf(MalformedEventException.class);
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(VALID.replace("\"amount\":5000", "\"amount\":50.5")))
                .isInstanceOf(MalformedEventException.class);
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(
                VALID.replace("3f6c1a2e-9b7d-4c1e-8a55-2d0f6b9e7a10", "not-a-uuid")))
                .isInstanceOf(MalformedEventException.class);
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(
                VALID.replace("2026-11-28T09:15:30.123456Z", "yesterday")))
                .isInstanceOf(MalformedEventException.class);
    }

    @Test
    void rejectsNonPositiveAmountsAndNegativeBalances() {
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(VALID.replace("\"amount\":5000", "\"amount\":0")))
                .isInstanceOf(MalformedEventException.class);
        assertThatThrownBy(() -> TransferCompletedEvent.fromJson(
                VALID.replace("\"fromBalanceAfter\":95000", "\"fromBalanceAfter\":-1")))
                .isInstanceOf(MalformedEventException.class);
    }
}
