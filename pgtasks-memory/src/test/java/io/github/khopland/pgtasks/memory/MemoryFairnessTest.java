package io.github.khopland.pgtasks.memory;

import io.github.khopland.pgtasks.test.tck.FairnessTck;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

class MemoryFairnessTest extends FairnessTck {

    @Override
    protected StoreFixture createFixture() {
        return new MemoryStoreFixture();
    }
}
