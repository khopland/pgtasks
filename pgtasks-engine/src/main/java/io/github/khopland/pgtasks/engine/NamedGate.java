package io.github.khopland.pgtasks.engine;

import io.github.khopland.pgtasks.engine.extension.ClaimGate;

/** A claim gate with the name of the extension that registered it, for health, logs and metrics. */
record NamedGate(String name, ClaimGate gate) {
}
