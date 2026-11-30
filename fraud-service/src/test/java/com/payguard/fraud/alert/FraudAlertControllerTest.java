package com.payguard.fraud.alert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.payguard.fraud.rules.RuleCode;
import com.payguard.fraud.rules.Severity;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

@ExtendWith(MockitoExtension.class)
class FraudAlertControllerTest {

    private static final UUID ACCOUNT = UUID.fromString("11111111-1111-1111-1111-111111111111");

    @Mock
    private FraudAlertRepository repository;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new FraudAlertController(repository)).build();
    }

    @Test
    void listsAlertsWithDetailsAsAJsonObject() throws Exception {
        when(repository.findAll(any(Pageable.class))).thenAnswer(invocation ->
                new PageImpl<>(List.of(alert()), invocation.getArgument(0), 1));

        mockMvc.perform(get("/api/v1/alerts"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].ruleCode").value("VELOCITY"))
                .andExpect(jsonPath("$.items[0].severity").value("MEDIUM"))
                .andExpect(jsonPath("$.items[0].status").value("OPEN"))
                .andExpect(jsonPath("$.items[0].details.count").value(6))
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.page").value(0));
    }

    @Test
    void filtersByStatusAndAccountWhenBothAreGiven() throws Exception {
        when(repository.findByStatusAndAccountId(eq(AlertStatus.OPEN), eq(ACCOUNT), any(Pageable.class)))
                .thenAnswer(invocation -> new PageImpl<>(List.of(alert()), invocation.getArgument(2), 1));

        mockMvc.perform(get("/api/v1/alerts").param("status", "OPEN").param("accountId", ACCOUNT.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1));
    }

    @Test
    void capsThePageSizeAndSortsNewestFirst() throws Exception {
        when(repository.findAll(any(Pageable.class))).thenAnswer(invocation ->
                new PageImpl<>(List.of(), invocation.getArgument(0), 0));

        mockMvc.perform(get("/api/v1/alerts").param("size", "5000").param("page", "-3"))
                .andExpect(status().isOk());

        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(repository).findAll(pageable.capture());
        assertThat(pageable.getValue().getPageSize()).isEqualTo(FraudAlertController.MAX_PAGE_SIZE);
        assertThat(pageable.getValue().getPageNumber()).isZero();
        assertThat(pageable.getValue().getSort().getOrderFor("createdAt")).isNotNull();
        assertThat(pageable.getValue().getSort().getOrderFor("createdAt").isDescending()).isTrue();
    }

    @Test
    void anUnknownStatusIsABadRequest() throws Exception {
        mockMvc.perform(get("/api/v1/alerts").param("status", "NOPE"))
                .andExpect(status().isBadRequest());
    }

    private static FraudAlert alert() {
        return new FraudAlert(UUID.randomUUID(), UUID.randomUUID(), ACCOUNT, RuleCode.VELOCITY, Severity.MEDIUM,
                "{\"count\":6,\"windowSeconds\":60,\"threshold\":5}", Instant.parse("2026-01-01T00:00:50Z"));
    }
}
