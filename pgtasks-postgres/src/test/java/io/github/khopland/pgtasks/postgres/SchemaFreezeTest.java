package io.github.khopland.pgtasks.postgres;

import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Released versioned files never change: a database that applied one would no longer match it, and
 * the runner, Flyway and Liquibase all refuse to start then. Change the schema with the next
 * versioned file instead (docs/operations.md, "Changing the schema"). What each release shipped is
 * its snapshot in {@code src/test/resources/.../released/<version>/} ({@link SchemaReleases}), which
 * the release workflow adds after every release.
 *
 * <p>Repeatable files may change, but each change must raise the {@code -- revision: <n>} in the
 * file's header, so the runner can tell a newer definition from an older one and an older node
 * never rolls a newer one back during a rolling deploy. Every revision's checksum is pinned here:
 * changing a file without raising its revision fails, and a new revision needs its checksum added.
 */
class SchemaFreezeTest {

    /** SHA-256 of each revision of each repeatable file, keyed {@code <name>@<revision>}. Add a line for every new revision. */
    static final Map<String, String> REVISIONS = Map.ofEntries(
        Map.entry("R__create_topic.sql@1", "3a279df53b1dcdf9d756e51dfef839921adc13c6baabc398f54a2dd619636ecb"),
        Map.entry("R__notify_ready.sql@1", "c4102b1de7fe4993e20f5f00c9966970ba1325fb821126d22e1e5fa01c0c5ae1"),
        Map.entry("R__notify_topic.sql@1", "4a5be1ca83f3c1b28962b576ea1a49c2fbb2dd6d510bcd622b273019fc960c63"),
        Map.entry("R__push.sql@1", "320cb6dfab7feb480d362bf6db9342b6dae1c6fe51710f7ac9aa7a026e4ef76e"),
        Map.entry("R__push_trigger.sql@1", "5fb0d16762ef26b2b09ac9e24a08005552cc0891c7374d911db8f125442d1358"),
        Map.entry("R__task_view.sql@1", "1991beb0c4a5308baf6f88c379a893ba49bd5dbcd1e5dd8c51eb12421f19cc4a"),
        Map.entry("R__task_view.sql@2", "4eb7065d29d66cd94509c68ab2d3e428304e62f165b4bfb96e9a8556b159c9c3"),
        Map.entry("R__task_view.sql@3", "9e361cd6f1128608c9f7be44dde37fad9367e81439f03da7d5b4eb3c101c38c7"),
        Map.entry("R__task_view.sql@4", "6b2d003b3e269ee11ae2e2a15068a9ba6ae8073c2759875945fe755ab8d9f0a7"),
        Map.entry("R__task_view.sql@5", "a761054c5c8f552a8c1d9ea0a267d765312f90a883b84efe037108bb75064689"),
        Map.entry("R__worker.sql@1", "0bb0ca7f75ba23063d016333ca92737972f72bd9d6edee417035e629e036405b")
    );

    @Test
    void every_repeatable_revision_is_pinned() {
        for (SchemaScript script : TaskSchema.scripts()) {
            if (!script.repeatable()) {
                continue;
            }
            String key = script.name() + "@" + script.revision();
            assertThat(script.revision()).as(script.name() + " carries a '-- revision: <n>' header of 1 or more").isPositive();
            assertThat(REVISIONS)
                .as(key + " (checksum " + script.checksum() + "): every change to a repeatable file must raise the revision in its header, "
                    + "and each new revision's checksum goes into SchemaFreezeTest.REVISIONS")
                .containsEntry(key, script.checksum());
            REVISIONS.keySet().stream().filter(each -> each.startsWith(script.name() + "@"))
                .forEach(each -> assertThat(Integer.parseInt(each.substring(each.indexOf('@') + 1)))
                    .as(each + " is pinned, so the shipped file can't go back to it or below").isLessThanOrEqualTo(script.revision()));
        }
    }

    @Test
    void released_versioned_files_are_unchanged() {
        Map<String, String> shipped = new TreeMap<>();
        TaskSchema.scripts().stream().filter(script -> !script.repeatable()).forEach(script -> shipped.put(script.name(), script.checksum()));

        for (String release : SchemaReleases.versions()) {
            SchemaReleases.scripts(release).stream().filter(script -> !script.repeatable()).forEach(script -> assertThat(shipped)
                .as(script.name() + " was released in " + release + ", so it must never change or go away; put the change in a new versioned file")
                .containsEntry(script.name(), script.checksum()));
        }
    }

}
