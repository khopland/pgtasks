/** Payload encryption: AES-GCM over any codec, key ids for rotation, keys per subject for crypto-shredding. */
module io.github.khopland.pgtasks.crypto {
    requires transitive io.github.khopland.pgtasks.engine;
    requires org.jspecify;

    exports io.github.khopland.pgtasks.crypto;
}
