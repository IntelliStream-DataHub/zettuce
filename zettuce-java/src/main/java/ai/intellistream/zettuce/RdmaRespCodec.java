package ai.intellistream.zettuce;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Zero-copy RESP2/RESP3 encoder and decoder operating directly on off-heap FFM {@link MemorySegment} buffers.
 *
 * @since 8.0
 */
public final class RdmaRespCodec {

    private static final byte CR = '\r';

    private static final byte LF = '\n';

    private RdmaRespCodec() {
    }

    /**
     * Reusable holder for decoded RESP reply values to avoid extra wrapper allocations on hot paths.
     */
    public static final class DecodeResult {

        public Object value;

        public String errorMessage;

        public long nextOffset;

        public boolean isError;

        public void reset() {
            this.value = null;
            this.errorMessage = null;
            this.nextOffset = 0;
            this.isError = false;
        }

    }

    /**
     * Compute exact encoded byte length of a RESP array command with UTF-8 string arguments.
     */
    public static int encodedLength(byte[]... args) {
        long total = 1L + intStringLen(args.length) + 2L; // *<argc>\r\n
        for (byte[] arg : args) {
            total += 1L + intStringLen(arg.length) + 2L + arg.length + 2L; // $<len>\r\n<bytes>\r\n
            if (total > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("Encoded RESP command exceeds maximum integer length");
            }
        }
        return (int) total;
    }

    /**
     * Encode a RESP command directly into an off-heap {@link MemorySegment} starting at {@code offset}.
     *
     * @return new offset after writing.
     */
    public static long encodeCommand(MemorySegment dst, long offset, byte[]... args) {
        long pos = offset;
        dst.set(ValueLayout.JAVA_BYTE, pos++, (byte) '*');
        pos = writePositiveInt(dst, pos, args.length);
        dst.set(ValueLayout.JAVA_BYTE, pos++, CR);
        dst.set(ValueLayout.JAVA_BYTE, pos++, LF);

        for (byte[] arg : args) {
            dst.set(ValueLayout.JAVA_BYTE, pos++, (byte) '$');
            pos = writePositiveInt(dst, pos, arg.length);
            dst.set(ValueLayout.JAVA_BYTE, pos++, CR);
            dst.set(ValueLayout.JAVA_BYTE, pos++, LF);
            if (arg.length > 0) {
                MemorySegment.copy(arg, 0, dst, ValueLayout.JAVA_BYTE, pos, arg.length);
                pos += arg.length;
            }
            dst.set(ValueLayout.JAVA_BYTE, pos++, CR);
            dst.set(ValueLayout.JAVA_BYTE, pos++, LF);
        }
        return pos;
    }

    /**
     * Compute exact encoded byte length of a 1-arg, 2-arg, or 3-arg ASCII/UTF-8 String command.
     */
    public static int encodedStringCommandLength(String... args) {
        long total = 1L + intStringLen(args.length) + 2L;
        for (String arg : args) {
            int utf8Len = utf8Length(arg);
            total += 1L + intStringLen(utf8Len) + 2L + utf8Len + 2L;
            if (total > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("Encoded RESP command exceeds maximum integer length");
            }
        }
        return (int) total;
    }

    /**
     * Encode a String command directly into an off-heap {@link MemorySegment} without allocating intermediate byte arrays for
     * ASCII arguments.
     */
    public static long encodeStringCommand(MemorySegment dst, long offset, String... args) {
        long pos = offset;
        dst.set(ValueLayout.JAVA_BYTE, pos++, (byte) '*');
        pos = writePositiveInt(dst, pos, args.length);
        dst.set(ValueLayout.JAVA_BYTE, pos++, CR);
        dst.set(ValueLayout.JAVA_BYTE, pos++, LF);

        for (String arg : args) {
            pos = writeBulkString(dst, pos, arg);
        }
        return pos;
    }

    /**
     * Specialized zero-allocation encoder for 2-argument commands such as {@code GET key} or {@code INCR key}.
     */
    public static long encodeCommand2(MemorySegment dst, long offset, byte[] cmdBytes, String arg1) {
        long pos = offset;
        // *2\r\n$<cmdLen>\r\n<cmd>\r\n
        MemorySegment.copy(cmdBytes, 0, dst, ValueLayout.JAVA_BYTE, pos, cmdBytes.length);
        pos += cmdBytes.length;
        return writeBulkString(dst, pos, arg1);
    }

    /**
     * Specialized zero-allocation encoder for 3-argument commands such as {@code SET key value}.
     */
    public static long encodeCommand3(MemorySegment dst, long offset, byte[] cmdBytes, String arg1, String arg2) {
        long pos = offset;
        MemorySegment.copy(cmdBytes, 0, dst, ValueLayout.JAVA_BYTE, pos, cmdBytes.length);
        pos += cmdBytes.length;
        pos = writeBulkString(dst, pos, arg1);
        return writeBulkString(dst, pos, arg2);
    }

    private static long writeBulkString(MemorySegment dst, long pos, String s) {
        int len = s.length();
        if (isAscii(s)) {
            // Fast path: pure ASCII — zero heap allocation
            dst.set(ValueLayout.JAVA_BYTE, pos++, (byte) '$');
            pos = writePositiveInt(dst, pos, len);
            dst.set(ValueLayout.JAVA_BYTE, pos++, CR);
            dst.set(ValueLayout.JAVA_BYTE, pos++, LF);
            for (int i = 0; i < len; i++) {
                dst.set(ValueLayout.JAVA_BYTE, pos++, (byte) s.charAt(i));
            }
        } else {
            // SE-1: always write the exact byte count produced by UTF-8 encoding
            // (including unpaired surrogates, which UTF-8 encodes as 1-byte '?').
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            dst.set(ValueLayout.JAVA_BYTE, pos++, (byte) '$');
            pos = writePositiveInt(dst, pos, bytes.length);
            dst.set(ValueLayout.JAVA_BYTE, pos++, CR);
            dst.set(ValueLayout.JAVA_BYTE, pos++, LF);
            if (bytes.length > 0) {
                MemorySegment.copy(bytes, 0, dst, ValueLayout.JAVA_BYTE, pos, bytes.length);
                pos += bytes.length;
            }
        }
        dst.set(ValueLayout.JAVA_BYTE, pos++, CR);
        dst.set(ValueLayout.JAVA_BYTE, pos++, LF);
        return pos;
    }

    /**
     * Decode one RESP2/RESP3 reply frame from {@code seg[start .. limit)}.
     *
     * @param seg off-heap memory segment containing received bytes
     * @param start start offset (inclusive)
     * @param limit end offset (exclusive)
     * @param rawBytes if {@code true}, bulk strings are decoded as {@code byte[]}; if {@code false}, as UTF-8 {@link String}
     * @param out reusable result holder populated on success
     * @return {@code true} if a full RESP frame was decoded, {@code false} if more bytes are needed
     */
    public static boolean decode(MemorySegment seg, long start, long limit, boolean rawBytes, DecodeResult out) {
        out.reset();
        if (start >= limit) {
            return false;
        }
        return decodeElement(seg, start, limit, rawBytes, out);
    }

    private static boolean decodeElement(MemorySegment seg, long start, long limit, boolean rawBytes, DecodeResult out) {
        if (start >= limit) {
            return false;
        }

        byte type = seg.get(ValueLayout.JAVA_BYTE, start);
        long pos = start + 1;

        switch (type) {
            case '+': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                int len = (int) (crlf - pos);
                out.value = rawBytes ? readBytes(seg, pos, len) : readString(seg, pos, len);
                out.nextOffset = crlf + 2;
                return true;
            }
            case '-': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                int len = (int) (crlf - pos);
                out.isError = true;
                out.errorMessage = readString(seg, pos, len);
                out.nextOffset = crlf + 2;
                return true;
            }
            case ':': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                out.value = parseLong(seg, pos, crlf);
                out.nextOffset = crlf + 2;
                return true;
            }
            case '$': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                long bulkLen = parseLong(seg, pos, crlf);
                long dataStart = crlf + 2;
                if (bulkLen < 0) {
                    out.value = null;
                    out.nextOffset = dataStart;
                    return true;
                }
                long dataEnd = dataStart + bulkLen;
                if (dataEnd + 2 > limit) {
                    return false;
                }
                int len = (int) bulkLen;
                out.value = rawBytes ? readBytes(seg, dataStart, len) : readString(seg, dataStart, len);
                out.nextOffset = dataEnd + 2;
                return true;
            }
            case '_': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                out.value = null;
                out.nextOffset = crlf + 2;
                return true;
            }
            case '#': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                out.value = (crlf > pos && seg.get(ValueLayout.JAVA_BYTE, pos) == 't');
                out.nextOffset = crlf + 2;
                return true;
            }
            case ',': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                out.value = Double.parseDouble(readString(seg, pos, (int) (crlf - pos)));
                out.nextOffset = crlf + 2;
                return true;
            }
            case '*': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                long count = parseLong(seg, pos, crlf);
                long cur = crlf + 2;
                if (count < 0) {
                    out.value = null;
                    out.nextOffset = cur;
                    return true;
                }
                List<Object> list = new ArrayList<>((int) count);
                DecodeResult child = new DecodeResult();
                for (int i = 0; i < count; i++) {
                    if (!decodeElement(seg, cur, limit, rawBytes, child)) {
                        return false;
                    }
                    list.add(child.isError ? new RdmaException(child.errorMessage) : child.value);
                    cur = child.nextOffset;
                }
                out.value = list;
                out.nextOffset = cur;
                return true;
            }
            case '%': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                long pairs = parseLong(seg, pos, crlf);
                long cur = crlf + 2;
                if (pairs < 0) {
                    out.value = null;
                    out.nextOffset = cur;
                    return true;
                }
                Map<Object, Object> map = new LinkedHashMap<>((int) pairs);
                DecodeResult kRes = new DecodeResult();
                DecodeResult vRes = new DecodeResult();
                for (int i = 0; i < pairs; i++) {
                    if (!decodeElement(seg, cur, limit, rawBytes, kRes)) {
                        return false;
                    }
                    cur = kRes.nextOffset;
                    if (!decodeElement(seg, cur, limit, rawBytes, vRes)) {
                        return false;
                    }
                    cur = vRes.nextOffset;
                    map.put(kRes.value, vRes.value);
                }
                out.value = map;
                out.nextOffset = cur;
                return true;
            }
            case '~': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return false;
                }
                long count = parseLong(seg, pos, crlf);
                long cur = crlf + 2;
                if (count < 0) {
                    out.value = null;
                    out.nextOffset = cur;
                    return true;
                }
                Set<Object> set = new LinkedHashSet<>((int) count);
                DecodeResult child = new DecodeResult();
                for (int i = 0; i < count; i++) {
                    if (!decodeElement(seg, cur, limit, rawBytes, child)) {
                        return false;
                    }
                    set.add(child.value);
                    cur = child.nextOffset;
                }
                out.value = set;
                out.nextOffset = cur;
                return true;
            }
            default:
                throw new RdmaException(
                        "Unexpected RESP type byte: " + (char) type + " (0x" + Integer.toHexString(type & 0xFF) + ")");
        }
    }

    /**
     * Zero-allocation RESP frame scanner: returns the next offset after one complete RESP2/RESP3 reply in
     * {@code seg[start .. limit)}, or {@code -1} if incomplete. Throws {@link RdmaException} on server error reply or malformed
     * frame.
     */
    public static long skipReply(MemorySegment seg, long start, long limit) {
        if (start >= limit) {
            return -1;
        }
        byte type = seg.get(ValueLayout.JAVA_BYTE, start);
        long pos = start + 1;
        switch (type) {
            case '+':
            case ':':
            case '_':
            case '#':
            case ',': {
                long crlf = findCrlf(seg, pos, limit);
                return crlf < 0 ? -1 : crlf + 2;
            }
            case '-': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return -1;
                }
                throw new RdmaException(readString(seg, pos, (int) (crlf - pos)));
            }
            case '$': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return -1;
                }
                long bulkLen = parseLong(seg, pos, crlf);
                long dataStart = crlf + 2;
                if (bulkLen < 0) {
                    return dataStart;
                }
                long end = dataStart + bulkLen + 2;
                return end > limit ? -1 : end;
            }
            case '*':
            case '~': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return -1;
                }
                long count = parseLong(seg, pos, crlf);
                long cur = crlf + 2;
                if (count < 0) {
                    return cur;
                }
                for (long i = 0; i < count; i++) {
                    cur = skipReply(seg, cur, limit);
                    if (cur < 0) {
                        return -1;
                    }
                }
                return cur;
            }
            case '%': {
                long crlf = findCrlf(seg, pos, limit);
                if (crlf < 0) {
                    return -1;
                }
                long pairs = parseLong(seg, pos, crlf);
                long cur = crlf + 2;
                if (pairs < 0) {
                    return cur;
                }
                for (long i = 0; i < pairs * 2; i++) {
                    cur = skipReply(seg, cur, limit);
                    if (cur < 0) {
                        return -1;
                    }
                }
                return cur;
            }
            default:
                throw new RdmaException("Unexpected RESP type byte: " + (char) type);
        }
    }

    /**
     * Find index of {@code \r} in {@code \r\n} within {@code [start, limit)}, or {@code -1} if not found.
     */
    private static long findCrlf(MemorySegment seg, long start, long limit) {
        long end = limit - 1;
        for (long i = start; i < end; i++) {
            if (seg.get(ValueLayout.JAVA_BYTE, i) == CR && seg.get(ValueLayout.JAVA_BYTE, i + 1) == LF) {
                return i;
            }
        }
        return -1;
    }

    private static long parseLong(MemorySegment seg, long start, long end) {
        long pos = start;
        boolean neg = false;
        if (pos < end && seg.get(ValueLayout.JAVA_BYTE, pos) == '-') {
            neg = true;
            pos++;
        }
        long val = 0;
        while (pos < end) {
            byte b = seg.get(ValueLayout.JAVA_BYTE, pos++);
            val = val * 10 + (b - '0');
        }
        return neg ? -val : val;
    }

    private static byte[] readBytes(MemorySegment seg, long start, int len) {
        byte[] bytes = new byte[len];
        if (len > 0) {
            MemorySegment.copy(seg, ValueLayout.JAVA_BYTE, start, bytes, 0, len);
        }
        return bytes;
    }

    private static String readString(MemorySegment seg, long start, int len) {
        if (len == 0) {
            return "";
        }
        // Common small strings ("PONG", "OK") fast path
        if (len == 2 && seg.get(ValueLayout.JAVA_BYTE, start) == 'O' && seg.get(ValueLayout.JAVA_BYTE, start + 1) == 'K') {
            return "OK";
        }
        if (len == 4 && seg.get(ValueLayout.JAVA_BYTE, start) == 'P' && seg.get(ValueLayout.JAVA_BYTE, start + 1) == 'O'
                && seg.get(ValueLayout.JAVA_BYTE, start + 2) == 'N' && seg.get(ValueLayout.JAVA_BYTE, start + 3) == 'G') {
            return "PONG";
        }
        byte[] bytes = readBytes(seg, start, len);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    static boolean isAscii(String s) {
        int len = s.length();
        for (int i = 0; i < len; i++) {
            if (s.charAt(i) >= 0x80) {
                return false;
            }
        }
        return true;
    }

    public static int utf8Length(String s) {
        int len = s.length();
        long utf8Len = len;
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            if (c >= 0x80) {
                utf8Len += utf8ExtraBytes(s, i);
                break;
            }
        }
        if (utf8Len > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("UTF-8 encoded string exceeds maximum integer length");
        }
        return (int) utf8Len;
    }

    private static long utf8ExtraBytes(String s, int start) {
        long extra = 0L;
        int len = s.length();
        for (int i = start; i < len; i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                continue;
            } else if (c < 0x800) {
                extra += 1L;
            } else if (Character.isHighSurrogate(c) && i + 1 < len && Character.isLowSurrogate(s.charAt(i + 1))) {
                extra += 2L; // 2 chars -> 4 UTF-8 bytes (+2)
                i++;
            } else if (Character.isSurrogate(c)) {
                // SE-1: StandardCharsets.UTF_8 replaces unpaired surrogates with '?' (1 byte -> +0 extra).
                continue;
            } else {
                extra += 2L;
            }
        }
        return extra;
    }

    private static int intStringLen(int v) {
        if (v < 10) {
            return 1;
        }
        if (v < 100) {
            return 2;
        }
        if (v < 1000) {
            return 3;
        }
        if (v < 10000) {
            return 4;
        }
        if (v < 100000) {
            return 5;
        }
        if (v < 1000000) {
            return 6;
        }
        if (v < 10000000) {
            return 7;
        }
        if (v < 100000000) {
            return 8;
        }
        if (v < 1000000000) {
            return 9;
        }
        return 10;
    }

    private static long writePositiveInt(MemorySegment dst, long pos, int v) {
        int digits = intStringLen(v);
        long end = pos + digits;
        long cur = end - 1;
        int n = v;
        do {
            dst.set(ValueLayout.JAVA_BYTE, cur--, (byte) ('0' + (n % 10)));
            n /= 10;
        } while (n > 0);
        return end;
    }

}
