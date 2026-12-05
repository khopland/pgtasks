package io.github.khopland.pgtasks;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PayloadCodecTest {

    private record Point(int x, int y) {

        byte[] toBytes() {
            return new byte[] {(byte) x, (byte) y, (byte) 0xff, 0};
        }

        static Point parse(byte[] bytes) {
            return new Point(bytes[0], bytes[1]);
        }
    }

    @Test
    void binary_payloads_are_stored_as_base64_text() {
        PayloadCodec<Point> codec = PayloadCodec.binary(Point::toBytes, Point::parse);

        String stored = codec.encode(new Point(3, 4));

        assertThat(stored).isEqualTo("AwT/AA==");
        assertThat(codec.decode(stored)).isEqualTo(new Point(3, 4));
        assertThat(codec.type()).isNull();
    }

    @Test
    void bytes_round_trip_whatever_they_hold() {
        byte[] bytes = {0, 1, (byte) 0x80, (byte) 0xff, '\n', '\''};

        assertThat(PayloadCodec.bytes().decode(PayloadCodec.bytes().encode(bytes))).containsExactly(bytes);
        assertThat(PayloadCodec.bytes().encode("hi".getBytes(StandardCharsets.UTF_8))).isEqualTo("aGk=");
    }

    /** As Protobuf's generated parseFrom(byte[]) does. */
    private static Point parseChecked(byte[] bytes) throws java.io.IOException {
        if (bytes.length < 2) {
            throw new java.io.IOException("truncated");
        }
        return new Point(bytes[0], bytes[1]);
    }

    @Test
    void a_parser_may_throw_checked_exceptions_like_protobufs() {
        PayloadCodec<Point> codec = PayloadCodec.binary(Point::toBytes, PayloadCodecTest::parseChecked);

        assertThat(codec.decode(codec.encode(new Point(3, 4)))).isEqualTo(new Point(3, 4));
        assertThatThrownBy(() -> codec.decode("AQ==")).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("truncated").hasCauseInstanceOf(java.io.IOException.class);
    }

    @Test
    void text_that_isnt_base64_fails_to_decode() {
        assertThatThrownBy(() -> PayloadCodec.bytes().decode("not base64!")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void gzip_compresses_large_payloads_and_reads_uncompressed_and_prefixed_ones_cleanly() {
        PayloadCodec<String> codec = PayloadCodec.gzip(PayloadCodec.string());
        String small = "hello world";
        String large = "repeated text ".repeat(200);
        String tricky = "gzip:literal-small";

        assertThat(codec.encode(small)).isEqualTo(small);
        assertThat(codec.decode(small)).isEqualTo(small);

        String compressed = codec.encode(large);
        assertThat(compressed).startsWith(PayloadCodec.GZIP_PREFIX);
        assertThat(compressed.length()).isLessThan(large.length() / 4);
        assertThat(codec.decode(compressed)).isEqualTo(large);

        // Even a small payload starting with "gzip:" round-trips losslessly.
        String encodedTricky = codec.encode(tricky);
        assertThat(encodedTricky).startsWith(PayloadCodec.GZIP_PREFIX);
        assertThat(codec.decode(encodedTricky)).isEqualTo(tricky);

        // Always-compress mode (minLength = 0) and corrupt gzip rejection.
        PayloadCodec<String> always = PayloadCodec.gzip(PayloadCodec.string(), 0);
        assertThat(always.encode(small)).startsWith(PayloadCodec.GZIP_PREFIX);
        assertThat(always.decode(always.encode(small))).isEqualTo(small);
        assertThatThrownBy(() -> codec.decode("gzip:not-valid-base64!")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.decode("gzip:aGVsbG8=")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void decode_receives_payload_type_directly_and_through_gzip() {
        PayloadCodec<String> versioned = new PayloadCodec<>() {
            @Override
            public String encode(String payload) {
                return payload;
            }

            @Override
            public String decode(String data) {
                return decode(data, null);
            }

            @Override
            public String decode(String data, String payloadType) {
                return (payloadType == null ? "none" : payloadType) + ":" + data;
            }

            @Override
            public String type() {
                return "v2";
            }
        };

        assertThat(versioned.decode("abc", "v1")).isEqualTo("v1:abc");
        assertThat(versioned.decode("abc", null)).isEqualTo("none:abc");

        PayloadCodec<String> gzipped = PayloadCodec.gzip(versioned, 0);
        String compressed = gzipped.encode("hello");
        assertThat(gzipped.type()).isEqualTo("v2");
        assertThat(gzipped.decode(compressed, "v1")).isEqualTo("v1:hello");
        assertThat(gzipped.decode("plain", "v1")).isEqualTo("v1:plain");
    }
}
