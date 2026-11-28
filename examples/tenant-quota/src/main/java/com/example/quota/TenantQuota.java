package com.example.quota;

import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.ExtensionData;
import io.github.khopland.pgtasks.engine.extension.HousekeepingJob;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.engine.extension.SettingKey;
import io.github.khopland.pgtasks.spi.ExtensionEntry;

/**
 * Holds each tenant to a number of pushes a day per topic: a push that would go past it is
 * refused with a {@link QuotaExceededException}, and nothing of it is written. The tenant is a
 * header of each task, {@code tenant} by default; a task without it counts as tenant
 * {@code none}. Days are UTC days by the store's clock.
 *
 * <p>Built on pgtasks's extension API alone, as an application's own extension would be:
 * <ul>
 *   <li>a per-topic setting, {@code quota.per-day}, set in code or overridden in configuration;</li>
 *   <li>a push hook that counts each tenant's pushes in the extension's data, in the push's own
 *       transaction, so a push that rolls back isn't counted;</li>
 *   <li>a leader job that forgets earlier days' counts;</li>
 *   <li>an operator view with today's counts, and Reset on each.</li>
 * </ul>
 * No table, migration or code per store: the counts are entries of the extension's data.
 */
public final class TenantQuota implements Extension {

    /** Pushes per tenant and day; zero, the default, leaves the topic without a quota. */
    public static final SettingKey<Long> PER_DAY = SettingKey.of("quota.per-day", Long.class, 0L, Long::valueOf)
        .checking(perDay -> {
            if (perDay < 0) {
                throw new IllegalArgumentException("a quota is zero (none) or more, not " + perDay);
            }
        });

    private final String header;

    /** Tenants by the {@code tenant} header. */
    public TenantQuota() {
        this("tenant");
    }

    /** Tenants by this header. */
    public TenantQuota(String header) {
        this.header = header;
    }

    @Override
    public List<SettingKey<?>> settings() {
        return List.of(PER_DAY);
    }

    @Override
    public void install(ExtensionContext context) {
        ExtensionData counts = context.data();
        context.pushHook(push -> {
            // Only for topics this node registers, whose settings it knows; others go through.
            long perDay = context.topicSetting(push.topic(), PER_DAY).orElse(0L);
            if (perDay <= 0) {
                return;
            }
            Map<String, Long> tasks = new LinkedHashMap<>();
            for (Creation<?> task : push.tasks()) {
                tasks.merge(task.headers().getOrDefault(header, "none"), 1L, Long::sum);
            }
            String today = today(context);
            for (Map.Entry<String, Long> tenant : tasks.entrySet()) {
                ExtensionEntry counted = counts.update(push.transaction(), today + "/" + push.topic().name() + "/" + tenant.getKey(),
                    count -> String.valueOf((count == null ? 0 : Long.parseLong(count)) + tenant.getValue())).orElseThrow();
                if (Long.parseLong(counted.value()) > perDay) {
                    // The push's transaction rolls back, and the count with it.
                    throw new QuotaExceededException(push.topic().name(), tenant.getKey(), perDay);
                }
            }
        });
        context.job(HousekeepingJob.leader("forget earlier days", Duration.ofHours(1), () -> context.transact("Forgetting earlier days' counts",
            transaction -> {
                String today = today(context);
                for (ExtensionEntry count : counts.list(transaction, "")) {
                    if (count.key().compareTo(today) < 0) {
                        counts.delete(transaction, count.key());
                    }
                }
                return null;
            })));
        context.operatorView(new OperatorView() {
            @Override
            public String name() {
                return "quotas";
            }

            @Override
            public String title() {
                return "Tenant quotas today";
            }

            @Override
            public String note() {
                return "Pushes per tenant and topic since midnight UTC. A push past the topic's quota.per-day is refused.";
            }

            @Override
            public List<Column> columns() {
                return List.of(Column.of("topic", "Topic", Column.Kind.TOPIC), Column.text("tenant", "Tenant"), Column.text("pushes", "Pushes"));
            }

            @Override
            public List<Row> rows() {
                String today = today(context);
                return context.transact("Reading today's quotas", transaction -> counts.list(transaction, today + "/")).stream()
                    .map(count -> {
                        String[] parts = count.key().split("/", 3);
                        return Row.of(count.key(), Map.of("topic", parts[1], "tenant", parts[2], "pushes", Long.valueOf(count.value())), "reset");
                    })
                    .toList();
            }

            @Override
            public List<Action> actions() {
                return List.of(Action.of("reset", "Reset", "The tenant may push its whole quota again today.",
                    key -> context.transact("Resetting " + key, transaction -> counts.delete(transaction, key))));
            }
        });
    }

    private static String today(ExtensionContext context) {
        return LocalDate.ofInstant(context.clock().instant(), ZoneOffset.UTC).toString();
    }
}
