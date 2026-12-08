package io.github.khopland.pgtasks.crypto;

import java.util.Base64;
import java.util.Map;

import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.PayloadContext;
import io.github.khopland.pgtasks.PayloadShreddedException;
import io.github.khopland.pgtasks.engine.PayloadCodecs;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PayloadEncryptionTest {

    private final KeyRing keys = KeyRing.generate();
    private final PayloadEncryption encryption = PayloadEncryption.builder(keys).subject(SubjectResolver.identifierPrefix('/')).build();
    private final PayloadCodec<String> codec = encryption.codec(PayloadCodec.string());

    private String encode(String identifier, String value) {
        return PayloadContext.of("orders", identifier).call(() -> codec.encode(value));
    }

    @Test
    void stores_ciphertext_under_the_key_id_and_decodes_it_back() {
        String stored = encode("customer-1/order-1", "secret");

        assertThat(stored).startsWith(PayloadEncryption.PREFIX).doesNotContain("secret").doesNotContain("customer-1");
        assertThat(PayloadEncryption.keyId(stored)).isEqualTo(keys.currentKeyId("customer-1"));
        assertThat(codec.decode(stored)).isEqualTo("secret");
        assertThat(codec.decode(stored, null)).isEqualTo("secret");
        assertThat(encode("customer-1/order-1", "secret")).as("a fresh nonce each time").isNotEqualTo(stored);
    }

    @Test
    void values_without_a_subject_use_the_shared_key() {
        String stored = codec.encode("no context");

        assertThat(PayloadEncryption.keyId(stored)).isEqualTo(keys.currentKeyId(null));
        assertThat(codec.decode(stored)).isEqualTo("no context");
    }

    @Test
    void rotated_keys_encrypt_new_values_and_old_ones_still_decrypt() {
        String before = codec.encode("old");
        String oldKey = PayloadEncryption.keyId(before).orElseThrow();

        String newKey = keys.rotate();
        String after = codec.encode("new");

        assertThat(newKey).isNotEqualTo(oldKey);
        assertThat(PayloadEncryption.keyId(after)).contains(newKey);
        assertThat(codec.decode(before)).isEqualTo("old");
        assertThat(codec.decode(after)).isEqualTo("new");

        String subjectBefore = encode("c-9/x", "a");
        keys.rotate("c-9");
        String subjectAfter = encode("c-9/y", "b");
        assertThat(PayloadEncryption.keyId(subjectAfter)).isNotEqualTo(PayloadEncryption.keyId(subjectBefore));
        assertThat(codec.decode(subjectBefore)).isEqualTo("a");
    }

    @Test
    void shredding_a_subject_makes_its_values_unreadable_and_leaves_the_others() {
        String gone = encode("customer-1/order-1", "first");
        String alsoGone = encode("customer-1/order-2", "second");
        String kept = encode("customer-2/order-1", "third");

        assertThat(keys.shred("customer-1")).isEqualTo(1);

        assertThat(encryption.isShredded(gone)).isTrue();
        assertThatThrownBy(() -> codec.decode(gone)).isInstanceOf(PayloadShreddedException.class)
            .satisfies(e -> assertThat(((PayloadShreddedException) e).keyId()).isEqualTo(PayloadEncryption.keyId(gone).orElseThrow()));
        assertThatThrownBy(() -> codec.decode(alsoGone)).isInstanceOf(PayloadShreddedException.class);
        assertThat(codec.decode(kept)).isEqualTo("third");
        assertThat(encryption.isShredded(kept)).isFalse();

        // New data of the subject gets a new key, and is readable.
        String later = encode("customer-1/order-3", "fourth");
        assertThat(codec.decode(later)).isEqualTo("fourth");
    }

    @Test
    void a_changed_value_or_a_swapped_key_id_does_not_decrypt() {
        String stored = codec.encode("amount=100");
        String body = stored.substring(stored.lastIndexOf(':') + 1);
        byte[] bytes = Base64.getDecoder().decode(body);
        bytes[bytes.length - 1] ^= 1;
        String changed = stored.substring(0, stored.lastIndexOf(':') + 1) + Base64.getEncoder().withoutPadding().encodeToString(bytes);
        assertThatThrownBy(() -> codec.decode(changed)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("doesn't decrypt");

        String other = keys.rotate();
        String swapped = PayloadEncryption.PREFIX + other + ":" + body;
        assertThatThrownBy(() -> codec.decode(swapped)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void plaintext_is_refused_unless_accepted() {
        assertThatThrownBy(() -> codec.decode("plain")).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("isn't encrypted");

        PayloadCodec<String> lenient = PayloadEncryption.builder(keys).acceptPlaintext(true).build().codec(PayloadCodec.string());
        assertThat(lenient.decode("plain")).isEqualTo("plain");
        assertThat(lenient.decode(lenient.encode("sealed"))).isEqualTo("sealed");
    }

    @Test
    void text_an_operator_typed_is_encrypted_for_its_subject_and_encrypted_text_is_kept() {
        String typed = PayloadContext.of("orders", "customer-3/order-1").call(() -> codec.encodeText("edited"));

        assertThat(typed).startsWith(PayloadEncryption.PREFIX);
        assertThat(PayloadEncryption.keyId(typed)).isEqualTo(keys.currentKeyId("customer-3"));
        assertThat(codec.decode(typed)).isEqualTo("edited");
        assertThat(codec.encodeText(typed)).isSameAs(typed);
    }

    @Test
    void subjects_come_from_the_value_the_identifier_or_a_header() {
        record Invoice(String customer) {
        }
        PayloadContext context = new PayloadContext("t", "c-1/x", Map.of("tenant", "acme"));

        assertThat(SubjectResolver.identifier().subject(context, "v")).isEqualTo("c-1/x");
        assertThat(SubjectResolver.identifierPrefix('/').subject(context, "v")).isEqualTo("c-1");
        assertThat(SubjectResolver.header("tenant").subject(context, "v")).isEqualTo("acme");
        assertThat(SubjectResolver.header("tenant").subject(null, "v")).isNull();
        SubjectResolver byValue = (where, value) -> value instanceof Invoice invoice ? invoice.customer() : null;
        assertThat(byValue.orElse(SubjectResolver.header("tenant")).subject(context, new Invoice("c-7"))).isEqualTo("c-7");
        assertThat(byValue.orElse(SubjectResolver.header("tenant")).subject(context, "v")).isEqualTo("acme");
        assertThat(SubjectResolver.none().subject(context, "v")).isNull();
    }

    @Test
    void wraps_a_whole_source_of_codecs_and_compresses_before_encrypting() {
        PayloadCodecs source = type -> type == Integer.class ? PayloadCodec.of(String::valueOf, Integer::valueOf) : null;
        PayloadCodecs wrapped = encryption.codecs(source);

        @SuppressWarnings("unchecked")
        PayloadCodec<Integer> integers = (PayloadCodec<Integer>) wrapped.codecFor(Integer.class);
        assertThat(integers).isNotNull();
        String stored = integers.encode(42);
        assertThat(stored).startsWith(PayloadEncryption.PREFIX);
        assertThat(integers.decode(stored)).isEqualTo(42);
        assertThat(wrapped.codecFor(Long.class)).isNull();

        PayloadCodec<String> zipped = encryption.codec(PayloadCodec.gzip(PayloadCodec.string(), 0));
        String long_ = "x".repeat(10_000);
        String sealed = zipped.encode(long_);
        assertThat(sealed.length()).isLessThan(1_000);
        assertThat(zipped.decode(sealed)).isEqualTo(long_);
    }

    @Test
    void encrypts_text_no_codec_writes() {
        String sealed = encryption.encrypt("output", "customer-5");

        assertThat(encryption.decrypt(sealed)).isEqualTo("output");
        keys.shred("customer-5");
        assertThatThrownBy(() -> encryption.decrypt(sealed)).isInstanceOf(PayloadShreddedException.class);
        assertThatThrownBy(() -> encryption.decrypt("plain")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void the_shredding_is_found_among_causes() {
        PayloadShreddedException shredded = new PayloadShreddedException("k-1");
        assertThat(PayloadShreddedException.in(new RuntimeException(new IllegalStateException(shredded)))).containsSame(shredded);
        assertThat(PayloadShreddedException.in(new RuntimeException())).isEmpty();
        assertThat(PayloadShreddedException.in(null)).isEmpty();
    }
}
