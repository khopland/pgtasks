/**
 * What a store implements: {@link io.github.khopland.pgtasks.spi.TaskStore}, its transactions and
 * notifier, found through {@link io.github.khopland.pgtasks.spi.StoreProvider}. Applications never
 * import or implement this package directly.
 *
 * <p><b>Store-author SPI stability.</b> This module evolves on a separate stability tier from
 * {@code pgtasks-api}: minor releases may add new operations to {@code TaskStore} (typically with
 * default methods or capability checks) and extend the store TCK. Custom stores should run the
 * TCK in {@code pgtasks-test} when upgrading minor versions.
 *
 * <p>Nothing here is null unless marked {@code @Nullable}.
 */
@NullMarked
package io.github.khopland.pgtasks.spi;

import org.jspecify.annotations.NullMarked;
