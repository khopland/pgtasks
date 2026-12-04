package io.github.khopland.pgtasks.memory;

import io.github.khopland.pgtasks.test.tck.CoalesceTck;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

class MemoryCoalesceTest extends CoalesceTck {

    @Override
    protected StoreFixture createFixture() {
        return new MemoryStoreFixture();
    }
}
