package com.payguard.payment.transfer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.payguard.payment.TestcontainersConfiguration;
import com.payguard.payment.support.TestDataFactory;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

/**
 * Full-stack idempotency behaviour against real PostgreSQL: HTTP -> controller -> service -> database.
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class IdempotencyIntegrationTest {

    private static final long INITIAL_BALANCE = 100_000L;

    @Autowired
    private WebApplicationContext webApplicationContext;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    private MockMvc mockMvc;
    private TestDataFactory data;
    private UUID fromId;
    private UUID toId;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
        data = new TestDataFactory(jdbcTemplate);
        data.reset();
        fromId = data.createAccount("INR", INITIAL_BALANCE);
        toId = data.createAccount("INR", INITIAL_BALANCE);
    }

    @Test
    void firstRequestCreatesAndRetryReplaysWithoutPostingTwice() throws Exception {
        String key = UUID.randomUUID().toString();
        String body = body(fromId, toId, 5_000, "INR");

        String firstTransferId = readTransferId(
                mockMvc.perform(transfer(body, key))
                        .andExpect(status().isCreated())
                        .andExpect(jsonPath("$.status").value("COMPLETED"))
                        .andExpect(jsonPath("$.fromBalanceAfter").value(95_000))
                        .andExpect(jsonPath("$.toBalanceAfter").value(105_000))
                        .andReturn().getResponse().getContentAsString());

        mockMvc.perform(transfer(body, key))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.transferId").value(firstTransferId))
                .andExpect(jsonPath("$.fromBalanceAfter").value(95_000))
                .andExpect(jsonPath("$.toBalanceAfter").value(105_000));

        assertThat(data.balanceOf(fromId)).isEqualTo(95_000);
        assertThat(data.balanceOf(toId)).isEqualTo(105_000);
        assertThat(data.countLedgerEntries()).isEqualTo(2);
        assertThat(data.countOutboxEvents()).isEqualTo(1);
        assertThat(data.idempotencyStatus(key)).isEqualTo("COMPLETED");
    }

    @Test
    void sameKeyWithDifferentPayloadIsRejectedWith409() throws Exception {
        String key = UUID.randomUUID().toString();

        mockMvc.perform(transfer(body(fromId, toId, 5_000, "INR"), key))
                .andExpect(status().isCreated());

        mockMvc.perform(transfer(body(fromId, toId, 9_000, "INR"), key))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_REUSED"));

        assertThat(data.balanceOf(fromId)).isEqualTo(95_000);
        assertThat(data.countLedgerEntries()).isEqualTo(2);
    }

    @Test
    void missingIdempotencyKeyIsRejectedWith400() throws Exception {
        mockMvc.perform(post("/api/v1/transfers")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body(fromId, toId, 5_000, "INR")))
                .andExpect(status().isBadRequest());

        assertThat(data.countLedgerEntries()).isZero();
    }

    @Test
    void insufficientFundsReturns422AndPostsNothing() throws Exception {
        String key = UUID.randomUUID().toString();

        mockMvc.perform(transfer(body(fromId, toId, INITIAL_BALANCE + 1, "INR"), key))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.code").value("INSUFFICIENT_FUNDS"));

        assertThat(data.balanceOf(fromId)).isEqualTo(INITIAL_BALANCE);
        assertThat(data.balanceOf(toId)).isEqualTo(INITIAL_BALANCE);
        assertThat(data.countLedgerEntries()).isZero();
        assertThat(data.countOutboxEvents()).isZero();
        assertThat(data.idempotencyStatus(key)).isEqualTo("FAILED");
    }

    @Test
    void failedKeyCanBeRetriedWithSamePayloadOnceTheCauseIsFixed() throws Exception {
        String key = UUID.randomUUID().toString();
        String body = body(fromId, toId, 150_000, "INR");

        mockMvc.perform(transfer(body, key)).andExpect(status().isUnprocessableEntity());
        assertThat(data.idempotencyStatus(key)).isEqualTo("FAILED");

        data.setBalance(fromId, 200_000);

        mockMvc.perform(transfer(body, key))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.fromBalanceAfter").value(50_000));

        assertThat(data.idempotencyStatus(key)).isEqualTo("COMPLETED");
        assertThat(data.countLedgerEntries()).isEqualTo(2);
    }

    @Test
    void selfTransferReturns422AndStoresNoIdempotencyRecord() throws Exception {
        String key = UUID.randomUUID().toString();

        mockMvc.perform(transfer(body(fromId, fromId, 100, "INR"), key))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.code").value("SELF_TRANSFER"));

        assertThat(data.countIdempotencyRecords("IN_PROGRESS")
                + data.countIdempotencyRecords("FAILED")
                + data.countIdempotencyRecords("COMPLETED")).isZero();
    }

    @Test
    void currencyMismatchReturns422() throws Exception {
        UUID usdAccount = data.createAccount("USD", 10_000);

        mockMvc.perform(transfer(body(fromId, usdAccount, 100, "INR"), UUID.randomUUID().toString()))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.code").value("CURRENCY_MISMATCH"));

        assertThat(data.countLedgerEntries()).isZero();
    }

    @Test
    void unknownAccountReturns404() throws Exception {
        mockMvc.perform(transfer(body(fromId, UUID.randomUUID(), 100, "INR"), UUID.randomUUID().toString()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("ACCOUNT_NOT_FOUND"));

        assertThat(data.balanceOf(fromId)).isEqualTo(INITIAL_BALANCE);
    }

    @Test
    @Timeout(60)
    void tenConcurrentRequestsWithTheSameKeyPostExactlyOnce() throws Exception {
        int requests = 10;
        String key = UUID.randomUUID().toString();
        String body = body(fromId, toId, 5_000, "INR");

        ExecutorService pool = Executors.newFixedThreadPool(requests);
        CountDownLatch ready = new CountDownLatch(requests);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < requests; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return mockMvc.perform(transfer(body, key)).andReturn().getResponse().getStatus();
                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            int created = 0;
            for (Future<Integer> future : futures) {
                int httpStatus = future.get(30, TimeUnit.SECONDS);
                // 201 = the winner; 200 = replay after the winner committed; 409 = collided while in flight.
                assertThat(httpStatus).isIn(200, 201, 409);
                if (httpStatus == 201) {
                    created++;
                }
            }
            assertThat(created).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }

        assertThat(data.balanceOf(fromId)).isEqualTo(95_000);
        assertThat(data.balanceOf(toId)).isEqualTo(105_000);
        assertThat(data.countLedgerEntries()).isEqualTo(2);
        assertThat(data.countOutboxEvents()).isEqualTo(1);
        assertThat(data.idempotencyStatus(key)).isEqualTo("COMPLETED");
    }

    private static MockHttpServletRequestBuilder transfer(String body, String idempotencyKey) {
        return post("/api/v1/transfers")
                .header("Idempotency-Key", idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .content(body);
    }

    private static String body(UUID from, UUID to, long amount, String currency) {
        return """
                {"fromAccountId":"%s","toAccountId":"%s","amount":%d,"currency":"%s"}
                """.formatted(from, to, amount, currency);
    }

    /** Pulls transferId out of the known response shape without needing a JSON library in the test. */
    private static String readTransferId(String responseJson) {
        String marker = "\"transferId\":\"";
        int start = responseJson.indexOf(marker) + marker.length();
        return responseJson.substring(start, responseJson.indexOf('"', start));
    }
}
