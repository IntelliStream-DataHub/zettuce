/**
 * Zero-dependency Java 22+ Foreign Function &amp; Memory (FFM) Valkey/Redis client backed by {@code zettuce-c}.
 * <p>
 * Place {@code zettuce-java} on {@code --module-path} and launch with
 * {@code --add-modules ai.intellistream.zettuce --enable-native-access=ai.intellistream.zettuce} to restrict Panama FFM
 * native access exclusively to this module instead of {@code ALL-UNNAMED}.
 */
module ai.intellistream.zettuce {
    exports ai.intellistream.zettuce;
}
