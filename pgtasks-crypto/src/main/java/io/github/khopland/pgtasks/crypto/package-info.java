/**
 * {@link io.github.khopland.pgtasks.crypto.PayloadEncryption}: a codec that encrypts what another
 * codec writes, with AES-GCM from the JDK, under keys a
 * {@link io.github.khopland.pgtasks.crypto.KeyProvider} holds; and
 * {@link io.github.khopland.pgtasks.crypto.KeyRing}, one that keeps them in memory. Nothing here is
 * null unless marked {@code @Nullable}.
 */
@NullMarked
package io.github.khopland.pgtasks.crypto;

import org.jspecify.annotations.NullMarked;
