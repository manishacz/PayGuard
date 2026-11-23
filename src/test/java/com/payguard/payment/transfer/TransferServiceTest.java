package com.payguard.payment.transfer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.UUID;

import com.payguard.payment.account.Account;
import com.payguard.payment.account.AccountRepository;
import com.payguard.payment.common.error.AccountNotFoundException;
import com.payguard.payment.common.error.CurrencyMismatchException;
import com.payguard.payment.common.error.IdempotencyConflictException;
import com.payguard.payment.common.error.InsufficientFundsException;
import com.payguard.payment.common.error.SelfTransferException;
import com.payguard.payment.idempotency.IdempotencyService;
import com.payguard.payment.idempotency.RequestHasher;
import com.payguard.payment.ledger.EntryType;
import com.payguard.payment.ledger.LedgerEntry;
import com.payguard.payment.ledger.LedgerEntryRepository;
import com.payguard.payment.outbox.OutboxWriter;
import com.payguard.payment.support.TestDataFactory;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.TransactionOperations;

@ExtendWith(MockitoExtension.class)
class TransferServiceTest {

    private static final UUID FROM_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private static final UUID TO_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final String KEY = "6f1c2c0e-8f55-4a52-9d5e-6c7a2d3f0b11";

    @Mock
    private AccountRepository accountRepository;
    @Mock
    private LedgerEntryRepository ledgerEntryRepository;
    @Mock
    private OutboxWriter outboxWriter;
    @Mock
    private IdempotencyService idempotencyService;

    private TransferService service;

    @BeforeEach
    void setUp() {
        service = new TransferService(accountRepository, ledgerEntryRepository, outboxWriter,
                idempotencyService, new RequestHasher(), TransactionOperations.withoutTransaction());
    }

    @Test
    void postsBalancedDoubleEntryAndCompletesTheKey() {
        Account from = TestDataFactory.newAccount(FROM_ID, "INR", 10_000);
        Account to = TestDataFactory.newAccount(TO_ID, "INR", 2_000);
        when(idempotencyService.claim(eq(KEY), anyString())).thenReturn(IdempotencyService.Claim.acquired());
        when(accountRepository.lockPair(FROM_ID, TO_ID)).thenReturn(List.of(from, to));

        TransferService.Result result = service.execute(KEY, request(5_000));

        assertThat(result.replayed()).isFalse();
        TransferResponse response = result.response();
        assertThat(response.status()).isEqualTo("COMPLETED");
        assertThat(response.fromBalanceAfter()).isEqualTo(5_000);
        assertThat(response.toBalanceAfter()).isEqualTo(7_000);
        assertThat(from.getBalance()).isEqualTo(5_000);
        assertThat(to.getBalance()).isEqualTo(7_000);

        ArgumentCaptor<LedgerEntry> entries = ArgumentCaptor.forClass(LedgerEntry.class);
        verify(ledgerEntryRepository, times(2)).save(entries.capture());
        LedgerEntry debit = entries.getAllValues().get(0);
        LedgerEntry credit = entries.getAllValues().get(1);
        assertThat(debit.getEntryType()).isEqualTo(EntryType.DEBIT);
        assertThat(debit.getAccountId()).isEqualTo(FROM_ID);
        assertThat(debit.getAmount()).isEqualTo(5_000);
        assertThat(debit.getBalanceAfter()).isEqualTo(5_000);
        assertThat(credit.getEntryType()).isEqualTo(EntryType.CREDIT);
        assertThat(credit.getAccountId()).isEqualTo(TO_ID);
        assertThat(credit.getAmount()).isEqualTo(5_000);
        assertThat(credit.getBalanceAfter()).isEqualTo(7_000);
        assertThat(debit.getTransferId()).isEqualTo(response.transferId()).isEqualTo(credit.getTransferId());

        verify(outboxWriter).recordTransferCompleted(
                eq(response.transferId()), eq(FROM_ID), eq(TO_ID), eq(5_000L), eq("INR"), eq(5_000L), eq(7_000L));
        verify(idempotencyService).complete(eq(KEY), contains(response.transferId().toString()));
        verify(idempotencyService, never()).fail(any(), any());
    }

    @Test
    void insufficientFundsLeavesBalancesUntouchedAndMarksKeyFailed() {
        Account from = TestDataFactory.newAccount(FROM_ID, "INR", 1_000);
        Account to = TestDataFactory.newAccount(TO_ID, "INR", 2_000);
        when(idempotencyService.claim(eq(KEY), anyString())).thenReturn(IdempotencyService.Claim.acquired());
        when(accountRepository.lockPair(FROM_ID, TO_ID)).thenReturn(List.of(from, to));

        assertThatThrownBy(() -> service.execute(KEY, request(5_000)))
                .isInstanceOf(InsufficientFundsException.class);

        assertThat(from.getBalance()).isEqualTo(1_000);
        assertThat(to.getBalance()).isEqualTo(2_000);
        verify(ledgerEntryRepository, never()).save(any());
        verifyNoInteractions(outboxWriter);
        verify(idempotencyService).fail(KEY, "INSUFFICIENT_FUNDS");
        verify(idempotencyService, never()).complete(any(), any());
    }

    @Test
    void currencyMismatchIsRejectedBeforeAnyMoneyMoves() {
        Account from = TestDataFactory.newAccount(FROM_ID, "INR", 10_000);
        Account to = TestDataFactory.newAccount(TO_ID, "USD", 2_000);
        when(idempotencyService.claim(eq(KEY), anyString())).thenReturn(IdempotencyService.Claim.acquired());
        when(accountRepository.lockPair(FROM_ID, TO_ID)).thenReturn(List.of(from, to));

        assertThatThrownBy(() -> service.execute(KEY, request(5_000)))
                .isInstanceOf(CurrencyMismatchException.class);

        assertThat(from.getBalance()).isEqualTo(10_000);
        assertThat(to.getBalance()).isEqualTo(2_000);
        verify(ledgerEntryRepository, never()).save(any());
        verify(idempotencyService).fail(KEY, "CURRENCY_MISMATCH");
    }

    @Test
    void unknownAccountIsReported() {
        Account from = TestDataFactory.newAccount(FROM_ID, "INR", 10_000);
        when(idempotencyService.claim(eq(KEY), anyString())).thenReturn(IdempotencyService.Claim.acquired());
        when(accountRepository.lockPair(FROM_ID, TO_ID)).thenReturn(List.of(from));

        assertThatThrownBy(() -> service.execute(KEY, request(5_000)))
                .isInstanceOf(AccountNotFoundException.class)
                .hasMessageContaining(TO_ID.toString());

        verify(idempotencyService).fail(KEY, "ACCOUNT_NOT_FOUND");
    }

    @Test
    void selfTransferIsRejectedWithoutTouchingIdempotencyOrAccounts() {
        TransferRequest selfTransfer = new TransferRequest(FROM_ID, FROM_ID, 100L, "INR");

        assertThatThrownBy(() -> service.execute(KEY, selfTransfer))
                .isInstanceOf(SelfTransferException.class);

        verifyNoInteractions(idempotencyService, accountRepository, ledgerEntryRepository, outboxWriter);
    }

    @Test
    void completedKeyIsReplayedWithoutPostingAgain() {
        TransferResponse cached = new TransferResponse(UUID.randomUUID(), "COMPLETED", 5_000, 7_000);
        when(idempotencyService.claim(eq(KEY), anyString()))
                .thenReturn(IdempotencyService.Claim.replayOf(cached.toJson()));

        TransferService.Result result = service.execute(KEY, request(5_000));

        assertThat(result.replayed()).isTrue();
        assertThat(result.response()).isEqualTo(cached);
        verifyNoInteractions(accountRepository, ledgerEntryRepository, outboxWriter);
        verify(idempotencyService, never()).complete(any(), any());
    }

    @Test
    void keyConflictPropagatesWithoutMarkingTheOriginalRequestFailed() {
        when(idempotencyService.claim(eq(KEY), anyString()))
                .thenThrow(IdempotencyConflictException.keyReuse(KEY));

        assertThatThrownBy(() -> service.execute(KEY, request(5_000)))
                .isInstanceOf(IdempotencyConflictException.class);

        verifyNoInteractions(accountRepository, ledgerEntryRepository, outboxWriter);
        verify(idempotencyService, never()).fail(any(), any());
    }

    @Test
    void unexpectedFailureRollsBackAndMarksKeyFailedAsInternalError() {
        when(idempotencyService.claim(eq(KEY), anyString())).thenReturn(IdempotencyService.Claim.acquired());
        when(accountRepository.lockPair(FROM_ID, TO_ID)).thenThrow(new IllegalStateException("database unavailable"));

        assertThatThrownBy(() -> service.execute(KEY, request(5_000)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("database unavailable");

        verify(idempotencyService).fail(KEY, "INTERNAL_ERROR");
    }

    @Test
    void responseSurvivesAJsonRoundTrip() {
        TransferResponse original = new TransferResponse(UUID.randomUUID(), "COMPLETED", 123_456_789_012L, 0L);

        assertThat(TransferResponse.fromJson(original.toJson())).isEqualTo(original);
    }

    private static TransferRequest request(long amount) {
        return new TransferRequest(FROM_ID, TO_ID, amount, "INR");
    }
}
