package io.github.khopland.pgtasks.crypto;

import java.util.Base64;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KeyRingTest {

    private static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);

    @Test
    void shared_keys_from_configuration_with_one_in_use() {
        KeyRing keys = KeyRing.create().add("2026-11", KEY).add("2026-12", KEY);

        assertThat(keys.currentKeyId(null)).contains("2026-11");
        keys.use("2026-12");
        assertThat(keys.encryptionKey(null).id()).isEqualTo("2026-12");
        assertThat(keys.decryptionKey("2026-11")).isPresent();
        assertThat(keys.keyIds()).containsExactly("2026-11", "2026-12");
        assertThat(keys.encryptionKey(null).toString()).isEqualTo("DataKey[2026-12]");

        assertThatThrownBy(() -> keys.add("2026-12", KEY)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> keys.use("nope")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void without_a_shared_key_values_without_a_subject_cant_be_encrypted() {
        KeyRing keys = KeyRing.create();

        assertThatThrownBy(() -> keys.encryptionKey(null)).isInstanceOf(IllegalStateException.class);
        assertThat(keys.encryptionKey("alice").id()).startsWith("s-");
    }

    @Test
    void subject_keys_are_made_once_rotated_and_shredded() {
        KeyRing keys = KeyRing.create();

        String first = keys.encryptionKey("alice@example.com").id();
        assertThat(keys.encryptionKey("alice@example.com").id()).isEqualTo(first);
        assertThat(first).doesNotContain("alice");
        String second = keys.rotate("alice@example.com");
        assertThat(keys.encryptionKey("alice@example.com").id()).isEqualTo(second);
        String bob = keys.encryptionKey("bob").id();

        assertThat(keys.shred("alice@example.com")).isEqualTo(2);
        assertThat(keys.decryptionKey(first)).isEmpty();
        assertThat(keys.decryptionKey(second)).isEmpty();
        assertThat(keys.decryptionKey(bob)).isPresent();
        assertThat(keys.currentKeyId("alice@example.com")).isEmpty();
        assertThat(keys.shred("nobody")).isZero();
    }

    @Test
    void deleting_one_key() {
        KeyRing keys = KeyRing.generate();
        String shared = keys.currentKeyId(null).orElseThrow();
        String subject = keys.encryptionKey("carol").id();

        assertThat(keys.delete(subject)).isTrue();
        assertThat(keys.encryptionKey("carol").id()).isNotEqualTo(subject);
        assertThat(keys.delete(shared)).isTrue();
        assertThat(keys.currentKeyId(null)).isEmpty();
        assertThat(keys.delete(shared)).isFalse();
    }

    @Test
    void keys_are_aes_with_plain_ids() {
        assertThatThrownBy(() -> DataKey.of("has space", new byte[32])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DataKey.of("a:b", new byte[32])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DataKey.of("short", new byte[10])).isInstanceOf(IllegalArgumentException.class);
        assertThat(DataKey.of("k.1_a-b", new byte[16]).id()).isEqualTo("k.1_a-b");
    }
}
