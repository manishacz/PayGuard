package com.payguard.payment.transfer;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

import com.payguard.payment.account.Account;
import com.payguard.payment.account.AccountRepository;
import com.payguard.payment.common.error.AccountNotFoundException;
import com.payguard.payment.common.error.CurrencyMismatchException;
import com.payguard.payment.common.error.PaymentException;
import com.payguard.payment.common.error.SelfTransferException;
import com.payguard.payment.idempotency.IdempotencyService;
import com.payguard.payment.idempotency.RequestHasher;
import com.payguard.payment.ledger.EntryType;
import com.payguard.payment.ledger.LedgerEntry;
import com.payguard.payment.ledger.LedgerEntryRepository;
import com.payguard.payment.outbox.OutboxWriter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Executes idempotent, atomic double-entry transfers.
 * <p>
 * Flow of {@link #execute}:
 * <ol>
 *   <li>Reject self-transfers (no state touched, nothing stored).</li>
 *   <li>Claim the Idempotency-Key in its own short transaction (replay, 409, or proceed).</li>
 *   <li>In ONE transaction: lock both accounts in a fixed order, check currency and funds, move the money,
 *       append the DEBIT and CREDIT ledger entries, write the outbox event, mark the key COMPLETED.</li>
 *   <li>If step 3 fails, it rolls back completely and the key is marked FAILED so the client can retry.</li>
 * </ol>
 * This method is deliberately not {@code @Transactional}: step 2 and step 4 need their own transactions,
 * and step 3's boundary is explicit via {@link TransactionOperations}.
 */
@Service
public class TransferService {

    private static final Logger log = LoggerFactory.getLogger(TransferService.class);

    private static final String UNEXPECTED_ERROR_CODE = "INTERNAL_ERROR";

    private final AccountRepository accountRepository;
    private final LedgerEntryRepository ledgerEntryRepository;
    private final OutboxWriter outboxWriter;
    private final IdempotencyService idempotencyService;
    private final RequestHasher requestHasher;
    private final TransactionOperations transactionOperations;

    public TransferService(AccountRepository accountRepository,
                           LedgerEntryRepository ledgerEntryRepository,
                           OutboxWriter outboxWriter,
                           IdempotencyService idempotencyService,
                           RequestHasher requestHasher,
                           TransactionOperations transactionOperations) {
        this.accountRepository = accountRepository;
        this.ledgerEntryRepository = ledgerEntryRepository;
        this.outboxWriter = outboxWriter;
        this.idempotencyService = idempotencyService;
        this.requestHasher = requestHasher;
        this.transactionOperations = transactionOperations;
    }

    /**
     * Outcome of {@link #execute}: the response, and whether it was replayed from an earlier request.
     */
    public record Result(TransferResponse response, boolean replayed) {
    }

    public Result execute(String idempotencyKey, TransferRequest request) {
        if (request.fromAccountId().equals(request.toAccountId())) {
            throw new SelfTransferException(request.fromAccountId());
        }

        String requestHash = requestHasher.hash(request.canonical());
        IdempotencyService.Claim claim = idempotencyService.claim(idempotencyKey, requestHash);
        if (claim.replay()) {
            log.info("transfer_replayed idempotencyKey={}", idempotencyKey);
            return new Result(TransferResponse.fromJson(claim.cachedResponse()), true);
        }

        try {
            TransferResponse response = transactionOperations.execute(status -> post(idempotencyKey, request));
            return new Result(Objects.requireNonNull(response, "transfer produced no response"), false);
        } catch (RuntimeException ex) {
            markFailed(idempotencyKey, ex);
            throw ex;
        }
    }

    /** The atomic unit of work. Runs inside a single database transaction. */
    private TransferResponse post(String idempotencyKey, TransferRequest request) {
        List<Account> locked = accountRepository.lockPair(request.fromAccountId(), request.toAccountId());
        Account from = find(locked, request.fromAccountId());
        Account to = find(locked, request.toAccountId());

        if (!request.currency().equals(from.getCurrency()) || !request.currency().equals(to.getCurrency())) {
            throw new CurrencyMismatchException(request.currency(), from.getCurrency(), to.getCurrency());
        }

        long amount = request.amount();
        from.debit(amount);
        to.credit(amount);

        UUID transferId = UUID.randomUUID();
        ledgerEntryRepository.save(
                new LedgerEntry(transferId, from.getId(), EntryType.DEBIT, amount, from.getBalance()));
        ledgerEntryRepository.save(
                new LedgerEntry(transferId, to.getId(), EntryType.CREDIT, amount, to.getBalance()));

        outboxWriter.recordTransferCompleted(transferId, from.getId(), to.getId(), amount, request.currency(),
                from.getBalance(), to.getBalance());

        TransferResponse response = new TransferResponse(
                transferId, TransferResponse.COMPLETED, from.getBalance(), to.getBalance());
        idempotencyService.complete(idempotencyKey, response.toJson());

        log.info("transfer_posted transferId={} from={} to={} amount={} currency={}",
                transferId, from.getId(), to.getId(), amount, request.currency());
        return response;
    }

    private static Account find(List<Account> accounts, UUID id) {
        return accounts.stream()
                .filter(account -> account.getId().equals(id))
                .findFirst()
                .orElseThrow(() -> new AccountNotFoundException(id));
    }

    private void markFailed(String idempotencyKey, RuntimeException cause) {
        String code = cause instanceof PaymentException paymentException
                ? paymentException.getCode()
                : UNEXPECTED_ERROR_CODE;
        try {
            idempotencyService.fail(idempotencyKey, code);
        } catch (RuntimeException failure) {
            // Never mask the original error; the key stays IN_PROGRESS and the limitation is documented.
            cause.addSuppressed(failure);
            log.error("idempotency_fail_mark_failed idempotencyKey={}", idempotencyKey, failure);
        }
    }
}
