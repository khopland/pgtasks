package io.github.khopland.pgtasks.memory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MemoryTransactionTest {

    @Test
    @DisplayName("A rollback gives the store's lock back even when an undo throws an Error")
    void an_error_in_an_undo_still_unlocks_the_store() throws Exception {
        InMemoryTaskStore store = new InMemoryTaskStore();
        List<String> undone = new ArrayList<>();
        StoreTransaction transaction = store.begin();
        transaction.onRollback(() -> undone.add("older"));
        transaction.onRollback(() -> {
            throw new AssertionError("broken undo");
        });

        assertThatThrownBy(transaction::rollback).isInstanceOf(AssertionError.class).hasMessage("broken undo");

        // Another thread, since the lock is reentrant: it would wait for good if the lock were kept.
        CompletableFuture<Void> next = CompletableFuture.runAsync(() -> {
            try (StoreTransaction later = store.begin()) {
                later.commit();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        next.get(10, TimeUnit.SECONDS);
        assertThat(undone).isEmpty();   // an Error isn't caught, so the older undo doesn't run
    }
}
