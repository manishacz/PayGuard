package com.payguard.payment.account;

import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

public interface AccountRepository extends JpaRepository<Account, UUID> {

    /**
     * Locks both accounts with {@code SELECT ... FOR UPDATE}, always in ascending {@code id} order.
     * <p>
     * The order is decided by PostgreSQL's {@code ORDER BY id} (uuid comparison), not by Java, so every
     * transaction acquires the two row locks in the same sequence regardless of transfer direction.
     * A -> B and B -> A therefore queue behind each other instead of deadlocking. (PostgreSQL's LockRows
     * node sits above the Sort node, so rows are locked in sorted order.)
     * <p>
     * Must run inside an existing transaction: a lock outside one is released immediately and protects nothing.
     * Returns fewer than two rows if an account does not exist; both ids must differ.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    @Query(value = "SELECT * FROM accounts WHERE id IN (:firstId, :secondId) ORDER BY id FOR UPDATE",
            nativeQuery = true)
    List<Account> lockPair(@Param("firstId") UUID firstId, @Param("secondId") UUID secondId);
}
