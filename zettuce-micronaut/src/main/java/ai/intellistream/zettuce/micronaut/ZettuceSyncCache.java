package ai.intellistream.zettuce.micronaut;

import ai.intellistream.zettuce.ValkeyRdmaConnection;
import ai.intellistream.zettuce.ValkeyRdmaPool;
import io.micronaut.cache.AsyncCache;
import io.micronaut.cache.SyncCache;
import io.micronaut.cache.interceptor.ParametersKey;
import io.micronaut.core.convert.ConversionService;
import io.micronaut.core.type.Argument;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Micronaut {@link SyncCache} implementation backed by {@link ValkeyRdmaPool}, unlocking Micronaut
 * {@code @Cacheable}, {@code @CachePut}, and {@code @CacheInvalidate} annotations over RDMA or TCP.
 *
 * @since 1.0
 */
public final class ZettuceSyncCache implements SyncCache<ValkeyRdmaPool> {

    /** Conservative default {@link ObjectInputFilter} allowing only safe JDK value types while blocking gadget classes. */
    public static final String DEFAULT_DESERIALIZATION_FILTER = "java.lang.*;java.util.UUID;java.time.*;!*";

    private static final java.lang.reflect.Field PARAMETERS_KEY_PARAMS_FIELD = resolveParametersKeyField();

    private static java.lang.reflect.Field resolveParametersKeyField() {
        try {
            java.lang.reflect.Field f = ParametersKey.class.getDeclaredField("params");
            f.setAccessible(true);
            return f;
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static final byte TAG_NULL = 0x00;
    private static final byte TAG_STRING = 0x01;
    private static final byte TAG_BYTES = 0x02;
    private static final byte TAG_JAVA_SER = 0x03;

    private static final byte[] CMD_SET = "SET".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] CMD_DEL = "DEL".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] CMD_SCAN = "SCAN".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] OPT_PX = "PX".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] OPT_NX = "NX".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] OPT_MATCH = "MATCH".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] OPT_COUNT = "COUNT".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] COUNT_256 = "256".getBytes(StandardCharsets.US_ASCII);

    private final String name;
    private final String keyPrefix;
    private final ValkeyRdmaPool pool;
    private final Duration expireAfterWrite;
    private final ConversionService conversionService;
    private final ObjectInputFilter deserializationFilter;
    private final ZettuceAsyncCache asyncView;

    public ZettuceSyncCache(
            String name,
            String keyPrefix,
            ValkeyRdmaPool pool,
            Duration expireAfterWrite,
            ConversionService conversionService) {
        this(name, keyPrefix, pool, expireAfterWrite, conversionService, null);
    }

    public ZettuceSyncCache(
            String name,
            String keyPrefix,
            ValkeyRdmaPool pool,
            Duration expireAfterWrite,
            ConversionService conversionService,
            ObjectInputFilter deserializationFilter) {
        this.name = Objects.requireNonNull(name, "cache name must not be null");
        String pfx = keyPrefix == null ? "" : keyPrefix;
        this.keyPrefix = pfx.length() + ":" + pfx + ":" + name.length() + ":" + name + ":";
        this.pool = Objects.requireNonNull(pool, "pool must not be null");
        this.expireAfterWrite = (expireAfterWrite != null && !expireAfterWrite.isZero() && !expireAfterWrite.isNegative())
                ? expireAfterWrite
                : null;
        this.conversionService = conversionService != null ? conversionService : ConversionService.SHARED;
        this.deserializationFilter = deserializationFilter != null
                ? deserializationFilter
                : ObjectInputFilter.Config.createFilter(DEFAULT_DESERIALIZATION_FILTER);
        this.asyncView = new ZettuceAsyncCache(this);
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public ValkeyRdmaPool getNativeCache() {
        return pool;
    }

    @Override
    public AsyncCache<ValkeyRdmaPool> async() {
        return asyncView;
    }

    @Override
    public <T> Optional<T> get(Object key, Argument<T> requiredType) {
        Objects.requireNonNull(key, "key must not be null");
        return pool.execute(c -> getOn(c, key, requiredType));
    }

    <T> Optional<T> getOn(ValkeyRdmaConnection c, Object key, Argument<T> requiredType) {
        byte[] rawKey = encodeKey(key);
        byte[] payload = c.getBytes(rawKey);
        if (payload == null) {
            return Optional.empty();
        }
        Object decoded = deserialize(payload);
        if (decoded == null) {
            return Optional.empty();
        }
        return convertValue(decoded, requiredType);
    }

    @Override
    public <T> T get(Object key, Argument<T> requiredType, Supplier<T> supplier) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(supplier, "supplier must not be null");
        Optional<T> existing = get(key, requiredType);
        if (existing.isPresent()) {
            return existing.get();
        }
        T computed = supplier.get();
        if (computed != null) {
            put(key, computed);
        }
        return computed;
    }

    @Override
    public <T> Optional<T> putIfAbsent(Object key, T value) {
        Objects.requireNonNull(key, "key must not be null");
        return pool.execute(c -> putIfAbsentOn(c, key, value));
    }

    @SuppressWarnings("unchecked")
    <T> Optional<T> putIfAbsentOn(ValkeyRdmaConnection c, Object key, T value) {
        byte[] rawKey = encodeKey(key);
        byte[] payload = serialize(value);
        Object res = expireAfterWrite != null
                ? c.executeRaw(CMD_SET, rawKey, payload, OPT_PX,
                        Long.toString(Math.max(1L, expireAfterWrite.toMillis())).getBytes(StandardCharsets.US_ASCII),
                        OPT_NX)
                : c.executeRaw(CMD_SET, rawKey, payload, OPT_NX);
        if (res != null) {
            return Optional.empty();
        }
        byte[] existing = c.getBytes(rawKey);
        if (existing == null) {
            return Optional.empty();
        }
        return Optional.ofNullable((T) deserialize(existing));
    }

    @Override
    public void put(Object key, Object value) {
        Objects.requireNonNull(key, "key must not be null");
        pool.execute(c -> {
            putOn(c, key, value);
            return null;
        });
    }

    void putOn(ValkeyRdmaConnection c, Object key, Object value) {
        if (value == null) {
            invalidateOn(c, key);
            return;
        }
        byte[] rawKey = encodeKey(key);
        byte[] payload = serialize(value);
        if (expireAfterWrite != null) {
            c.executeRaw(CMD_SET, rawKey, payload, OPT_PX,
                    Long.toString(Math.max(1L, expireAfterWrite.toMillis())).getBytes(StandardCharsets.US_ASCII));
        } else {
            c.setBytes(rawKey, payload);
        }
    }

    @Override
    public void invalidate(Object key) {
        Objects.requireNonNull(key, "key must not be null");
        pool.execute(c -> {
            invalidateOn(c, key);
            return null;
        });
    }

    void invalidateOn(ValkeyRdmaConnection c, Object key) {
        c.executeRaw(CMD_DEL, encodeKey(key));
    }

    @Override
    public void invalidateAll() {
        pool.execute(c -> {
            invalidateAllOn(c);
            return null;
        });
    }

    void invalidateAllOn(ValkeyRdmaConnection c) {
        byte[] pattern = (escapeGlob(keyPrefix) + "*").getBytes(StandardCharsets.UTF_8);
        String cursor = "0";
        do {
            Object reply = c.executeRaw(CMD_SCAN, cursor.getBytes(StandardCharsets.US_ASCII), OPT_MATCH, pattern,
                    OPT_COUNT, COUNT_256);
            if (!(reply instanceof List<?> pair) || pair.size() < 2) {
                break;
            }
            cursor = asString(pair.get(0));
            if (pair.get(1) instanceof List<?> keys && !keys.isEmpty()) {
                deleteBatch(c, keys);
            }
        } while (!"0".equals(cursor));
    }

    private static String escapeGlob(String literal) {
        StringBuilder sb = new StringBuilder(literal.length() + 4);
        for (int i = 0; i < literal.length(); i++) {
            char ch = literal.charAt(i);
            if (ch == '\\' || ch == '*' || ch == '?' || ch == '[' || ch == ']') {
                sb.append('\\');
            }
            sb.append(ch);
        }
        return sb.toString();
    }

    private static void deleteBatch(ValkeyRdmaConnection c, List<?> keys) {
        List<byte[]> args = new ArrayList<>(keys.size() + 1);
        args.add(CMD_DEL);
        for (Object k : keys) {
            if (k instanceof byte[] b) {
                args.add(b);
            } else if (k != null) {
                args.add(k.toString().getBytes(StandardCharsets.UTF_8));
            }
        }
        if (args.size() > 1) {
            c.executeRaw(args.toArray(byte[][]::new));
        }
    }

    private byte[] encodeKey(Object key) {
        return (keyPrefix + encodeKeyComponent(key)).getBytes(StandardCharsets.UTF_8);
    }

    private static String encodeKeyComponent(Object key) {
        if (key == null) {
            return "n:";
        }
        if (key instanceof String s) {
            return "s:" + s;
        }
        if (key instanceof byte[] b) {
            return "b:" + Base64.getEncoder().encodeToString(b);
        }
        if (key instanceof ParametersKey pk) {
            try {
                Object[] params = (Object[]) PARAMETERS_KEY_PARAMS_FIELD.get(pk);
                return "pk:" + encodeKeyComponent(params != null ? params : new Object[0]);
            } catch (IllegalAccessException e) {
                throw new IllegalStateException("Unable to access ParametersKey arguments", e);
            }
        }
        if (key instanceof Object[] arr) {
            StringBuilder sb = new StringBuilder("a:").append(arr.length).append(':');
            for (Object elem : arr) {
                String enc = encodeKeyComponent(elem);
                sb.append(enc.length()).append(':').append(enc).append(',');
            }
            return sb.toString();
        }
        if (key instanceof List<?> list) {
            StringBuilder sb = new StringBuilder("l:").append(list.size()).append(':');
            for (Object elem : list) {
                String enc = encodeKeyComponent(elem);
                sb.append(enc.length()).append(':').append(enc).append(',');
            }
            return sb.toString();
        }
        if (key instanceof Set<?> set) {
            List<String> encoded = new ArrayList<>(set.size());
            for (Object elem : set) {
                encoded.add(encodeKeyComponent(elem));
            }
            encoded.sort(String::compareTo);
            StringBuilder sb = new StringBuilder("set:").append(encoded.size()).append(':');
            for (String enc : encoded) {
                sb.append(enc.length()).append(':').append(enc).append(',');
            }
            return sb.toString();
        }
        if (key instanceof Map<?, ?> map) {
            List<String> encoded = new ArrayList<>(map.size());
            for (Map.Entry<?, ?> e : map.entrySet()) {
                String kEnc = encodeKeyComponent(e.getKey());
                String vEnc = encodeKeyComponent(e.getValue());
                encoded.add(kEnc.length() + ":" + kEnc + "=" + vEnc.length() + ":" + vEnc);
            }
            encoded.sort(String::compareTo);
            StringBuilder sb = new StringBuilder("map:").append(encoded.size()).append(':');
            for (String enc : encoded) {
                sb.append(enc.length()).append(':').append(enc).append(',');
            }
            return sb.toString();
        }
        if (key instanceof Date date) {
            return "d:" + date.getTime();
        }
        if (key instanceof Number || key instanceof Boolean || key instanceof Character
                || key instanceof Enum<?> || key instanceof UUID) {
            return "v:" + key.getClass().getName() + ":" + key;
        }
        String str = key.toString();
        String clsName = key.getClass().getName();
        if (str == null
                || str.equals(clsName + "@" + Integer.toHexString(System.identityHashCode(key)))
                || str.equals(clsName + "@" + Integer.toHexString(key.hashCode()))) {
            throw new IllegalArgumentException(
                    "Cache key type " + clsName
                            + " must override toString() with a non-null deterministic value or be String/byte[]/Number/Date/List/Set/Map/ParametersKey");
        }
        return "o:" + clsName + ":" + str;
    }

    private byte[] serialize(Object value) {
        if (value == null) {
            return new byte[] { TAG_NULL };
        }
        if (value instanceof String s) {
            byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
            byte[] out = new byte[utf8.length + 1];
            out[0] = TAG_STRING;
            System.arraycopy(utf8, 0, out, 1, utf8.length);
            return out;
        }
        if (value instanceof byte[] b) {
            byte[] out = new byte[b.length + 1];
            out[0] = TAG_BYTES;
            System.arraycopy(b, 0, out, 1, b.length);
            return out;
        }
        if (!(value instanceof Serializable)) {
            throw new IllegalArgumentException(
                    "ZettuceSyncCache values must be String, byte[], or Serializable; got " + value.getClass().getName());
        }
        if (deserializationFilter != null) {
            ObjectInputFilter.Status status = deserializationFilter.checkInput(new ObjectInputFilter.FilterInfo() {
                @Override public Class<?> serialClass() { return value.getClass(); }
                @Override public long arrayLength() { return -1L; }
                @Override public long depth() { return 1L; }
                @Override public long references() { return 1L; }
                @Override public long streamBytes() { return 0L; }
            });
            if (status == ObjectInputFilter.Status.REJECTED) {
                throw new IllegalArgumentException(
                        "Cache value class " + value.getClass().getName()
                                + " is rejected by zettuce.cache-deserialization-filter; configure an allowlist pattern to permit it");
            }
        }
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
            baos.write(TAG_JAVA_SER);
            try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
                oos.writeObject(value);
                oos.flush();
            }
            return baos.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to serialize cache value", e);
        }
    }

    private Object deserialize(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return null;
        }
        return switch (bytes[0]) {
            case TAG_NULL -> null;
            case TAG_STRING -> new String(bytes, 1, bytes.length - 1, StandardCharsets.UTF_8);
            case TAG_BYTES -> {
                byte[] copy = new byte[bytes.length - 1];
                System.arraycopy(bytes, 1, copy, 0, copy.length);
                yield copy;
            }
            case TAG_JAVA_SER -> {
                try (ObjectInputStream ois = new ObjectInputStream(
                        new ByteArrayInputStream(bytes, 1, bytes.length - 1))) {
                    if (deserializationFilter != null) {
                        ois.setObjectInputFilter(deserializationFilter);
                    }
                    yield ois.readObject();
                } catch (IOException | ClassNotFoundException e) {
                    throw new IllegalStateException("Failed to deserialize cache value", e);
                }
            }
            default -> new String(bytes, StandardCharsets.UTF_8);
        };
    }

    @SuppressWarnings("unchecked")
    private <T> Optional<T> convertValue(Object decoded, Argument<T> requiredType) {
        if (requiredType == null || requiredType.getType().isInstance(decoded)) {
            return Optional.of((T) decoded);
        }
        return conversionService.convert(decoded, requiredType);
    }

    private static String asString(Object o) {
        if (o == null) return "0";
        if (o instanceof byte[] b) return new String(b, StandardCharsets.UTF_8);
        return o.toString();
    }

}
