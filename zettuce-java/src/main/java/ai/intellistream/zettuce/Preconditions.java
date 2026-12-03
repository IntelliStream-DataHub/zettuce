package ai.intellistream.zettuce;

/**
 * Minimal zero-dependency precondition checks for the standalone Valkey RDMA FFM client.
 */
final class Preconditions {

    private Preconditions() {
    }

    static void notNull(Object obj, String message) {
        if (obj == null) {
            throw new IllegalArgumentException(message);
        }
    }

    static void notEmpty(String s, String message) {
        if (s == null || s.isEmpty()) {
            throw new IllegalArgumentException(message);
        }
    }

    static void notEmpty(Object[] arr, String message) {
        if (arr == null || arr.length == 0) {
            throw new IllegalArgumentException(message);
        }
    }

    static void isTrue(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }

}
