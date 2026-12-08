package io.github.khopland.pgtasks.memory;

import io.github.khopland.pgtasks.test.tck.RunningTaskTck;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

class MemoryRunningTaskTest extends RunningTaskTck {

    @Override
    protected StoreFixture createFixture() {
        return new MemoryStoreFixture();
    }
}
