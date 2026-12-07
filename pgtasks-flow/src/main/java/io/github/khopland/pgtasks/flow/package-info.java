/**
 * Durable workflows: a {@link io.github.khopland.pgtasks.flow.Workflow} is plain Java whose
 * {@link io.github.khopland.pgtasks.flow.Flow} calls (steps, and later waits) are journaled in the
 * database, so a run survives crashes and deploys and continues where it stopped, on any node.
 * Register workflows with {@link io.github.khopland.pgtasks.flow.Flows}, an engine extension.
 *
 * <p><b>Incubating:</b> the API may change in any release until it is declared stable.
 */
@NullMarked
package io.github.khopland.pgtasks.flow;

import org.jspecify.annotations.NullMarked;
