package io.github.khopland.pgtasks.memory;

import io.github.khopland.pgtasks.test.tck.ExpiryTck;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

class MemoryExpiryTest extends ExpiryTck {

    @Override
    protected StoreFixture createFixture() {
        return new MemoryStoreFixture();
    }
}
