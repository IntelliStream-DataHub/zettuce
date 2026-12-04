/*-------------------------------------------------------------------------
 *
 * ZettuceCodec.java
 *      Zero-dependency pluggable key/value serialization codec SPI.
 *
 * BIG PICTURE
 * -----------
 * Enables strongly typed Java connections, pools, caches, Spring templates,
 * and Micronaut caches to plug in custom binary/JSON/Protobuf/Avro/Kryo
 * serializers without adding any dependency to `zettuce-java`.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Pluggable key/value serialization codec for {@link ZettuceTypedConnection}, {@link ZettuceTypedPool}, and
 * framework integrations.
 *
 * @param <K> logical key type
 * @param <V> logical value type
 * @since 1.0
 */
public interface ZettuceCodec<K, V> {

    /** Encode a key into raw RESP bulk bytes. */
    byte[] encodeKey(K key);

    /** Decode raw RESP bulk bytes back into a key. */
    K decodeKey(byte[] bytes);

    /** Encode a value into raw RESP bulk bytes. */
    byte[] encodeValue(V value);

    /** Decode raw RESP bulk bytes back into a value. */
    V decodeValue(byte[] bytes);

    /** Built-in UTF-8 {@code ZettuceCodec<String, String>}. */
    static ZettuceCodec<String, String> utf8() {
        return StringCodec.INSTANCE;
    }

    /** Built-in zero-copy pass-through {@code ZettuceCodec<byte[], byte[]>}. */
    static ZettuceCodec<byte[], byte[]> byteArray() {
        return ByteArrayCodec.INSTANCE;
    }

    /** Built-in {@code ZettuceCodec<String, ByteBuffer>} (UTF-8 keys, binary {@link ByteBuffer} values). */
    static ZettuceCodec<String, ByteBuffer> utf8ByteBuffer() {
        return Utf8ByteBufferCodec.INSTANCE;
    }

    /** UTF-8 String key/value codec. */
    final class StringCodec implements ZettuceCodec<String, String> {

        public static final StringCodec INSTANCE = new StringCodec();

        private StringCodec() {
        }

        @Override
        public byte[] encodeKey(String key) {
            Preconditions.notNull(key, "key must not be null");
            return key.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decodeKey(byte[] bytes) {
            return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
        }

        @Override
        public byte[] encodeValue(String value) {
            Preconditions.notNull(value, "value must not be null");
            return value.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decodeValue(byte[] bytes) {
            return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
        }

    }

    /** Zero-copy pass-through raw {@code byte[]} key/value codec. */
    final class ByteArrayCodec implements ZettuceCodec<byte[], byte[]> {

        public static final ByteArrayCodec INSTANCE = new ByteArrayCodec();

        private ByteArrayCodec() {
        }

        @Override
        public byte[] encodeKey(byte[] key) {
            Preconditions.notNull(key, "key must not be null");
            return key;
        }

        @Override
        public byte[] decodeKey(byte[] bytes) {
            return bytes;
        }

        @Override
        public byte[] encodeValue(byte[] value) {
            Preconditions.notNull(value, "value must not be null");
            return value;
        }

        @Override
        public byte[] decodeValue(byte[] bytes) {
            return bytes;
        }

    }

    /** UTF-8 String key + binary {@link ByteBuffer} value codec. */
    final class Utf8ByteBufferCodec implements ZettuceCodec<String, ByteBuffer> {

        public static final Utf8ByteBufferCodec INSTANCE = new Utf8ByteBufferCodec();

        private Utf8ByteBufferCodec() {
        }

        @Override
        public byte[] encodeKey(String key) {
            Preconditions.notNull(key, "key must not be null");
            return key.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decodeKey(byte[] bytes) {
            return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
        }

        @Override
        public byte[] encodeValue(ByteBuffer value) {
            Preconditions.notNull(value, "value must not be null");
            ByteBuffer dup = value.duplicate();
            byte[] out = new byte[dup.remaining()];
            dup.get(out);
            return out;
        }

        @Override
        public ByteBuffer decodeValue(byte[] bytes) {
            return bytes == null ? null : ByteBuffer.wrap(bytes);
        }

    }

}
