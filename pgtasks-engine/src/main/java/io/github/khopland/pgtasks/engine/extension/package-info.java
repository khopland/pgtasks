/**
 * For adding a feature to the engine without changing it: an
 * {@link io.github.khopland.pgtasks.engine.extension.Extension} installs its hooks through an
 * {@link io.github.khopland.pgtasks.engine.extension.ExtensionContext}: claim gates, push and
 * completion hooks, batch listeners, handler decorators, observers, jobs, notification channels,
 * typed settings, operator views, its own data in the store, and store capabilities. Applications
 * that only push and handle tasks never need this package. See docs/extensions.md, and
 * {@code EveryStore} in pgtasks-junit to test an extension on every store.
 *
 * <p><b>Incubating until 1.0.</b> This package changes in minor releases while extensions show
 * what they need: a release may rename, change or remove what is here, and says so in its
 * changelog. The interfaces the engine implements ({@code ExtensionContext}, its {@code Job} and
 * {@code Channel}, {@code ExtensionData}, and the hooks' {@code Pushing} and {@code Completing})
 * get new methods in any release; don't implement them.
 *
 * <p>Nothing here is null unless marked {@code @Nullable}.
 */
@NullMarked
package io.github.khopland.pgtasks.engine.extension;

import org.jspecify.annotations.NullMarked;
