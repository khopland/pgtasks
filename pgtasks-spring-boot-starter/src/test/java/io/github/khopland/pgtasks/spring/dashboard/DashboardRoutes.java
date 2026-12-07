package io.github.khopland.pgtasks.spring.dashboard;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The routes the dashboard calls, and a call of every route the way the page makes it. The page's
 * build writes its ROUTES table (src/main/dashboard/src/api/routes.ts in pgtasks-http) to
 * routes.json beside it.
 */
final class DashboardRoutes {

    static final String LOCATION = "META-INF/pgtasks/dashboard/";

    @FunctionalInterface
    interface Sender {
        /** @return the status, and the body after a space */
        String send(String method, String url, String body) throws Exception;
    }

    private DashboardRoutes() {
    }

    /** One of the dashboard's built files. */
    static String file(String name) throws IOException {
        try (InputStream in = DashboardRoutes.class.getClassLoader().getResourceAsStream(LOCATION + name)) {
            assertThat(in).as(name + " is built").isNotNull();
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /** Name to method and path template. */
    static Map<String, String[]> routes() throws IOException {
        Map<String, String[]> routes = new LinkedHashMap<>();
        for (Map.Entry<String, JsonNode> route : JsonMapper.builder().build().readTree(file("routes.json")).properties()) {
            routes.put(route.getKey(), new String[] {route.getValue().get(0).asString(), route.getValue().get(1).asString()});
        }
        return routes;
    }

    /**
     * Calls every route against an endpoint and expects success. The app has topic {@code work},
     * an empty topic {@code scratch} to delete, and the {@link ParkedTopics} extension; the task
     * has finished. A route added to the page without an example here fails.
     *
     * <p>Editing a payload is the one route answered otherwise: the finished task isn't a dead
     * letter (409), or the endpoint hides values, so no one may edit one (403). Either answer
     * comes from the route's own checks, so the route exists.
     */
    static void callEvery(Sender http, String endpoint, long taskId) throws Exception {
        Map<String, String[]> examples = new LinkedHashMap<>();
        // name -> param, query, body
        examples.put("overview", new String[] {"", null, null});
        examples.put("topic", new String[] {"topic=work", null, null});
        examples.put("deadLetters", new String[] {"topic=work", "limit=50", null});
        examples.put("revive", new String[] {"topic=work", null, "{\"ids\": \"999999\"}"});
        examples.put("discard", new String[] {"topic=work", null, "{\"error\": \"java.lang.IllegalStateException\"}"});
        examples.put("tasks", new String[] {"topic=work", "state=scheduled,retrying&identifier=nobody", null});
        examples.put("finished", new String[] {"topic=work", "outcome=succeeded&identifier=nobody&order=newest", null});
        examples.put("release", new String[] {"topic=work", null, "{\"ids\": \"999999\"}"});
        examples.put("runNow", new String[] {"topic=work", null, "{\"ids\": \"999999\"}"});
        examples.put("cancel", new String[] {"topic=work", null, "{\"ids\": \"999999\"}"});
        examples.put("purge", new String[] {"topic=work", null, "{\"outcome\": \"succeeded\", \"before\": \"2000-01-01T00:00:00Z\"}"});
        examples.put("deleteTopic", new String[] {"topic=scratch", null, null});
        examples.put("pause", new String[] {"topic=work", null, "{}"});
        examples.put("resume", new String[] {"topic=work", null, "{}"});
        examples.put("search", new String[] {"", "reference=nobody&limit=10", null});
        examples.put("task", new String[] {"id=" + taskId, null, null});
        examples.put("flow", new String[] {"id=" + taskId, "limit=50", null});
        examples.put("reviveWithPayload", new String[] {"id=" + taskId, null, "{\"payload\": \"edited\"}"});
        examples.put("replay", new String[] {"id=" + taskId, null, "{}"});
        Map<String, Set<Integer>> otherwise = Map.of("reviveWithPayload", Set.of(403, 409));
        examples.put("extension", new String[] {"view=parking", null, null});
        examples.put("extensionRow", new String[] {"view=parking", "key=work", null});
        examples.put("extensionAction", new String[] {"view=parking&action=park", null, "{\"topic\": \"work\"}"});

        Map<String, String[]> routes = routes();
        assertThat(routes.keySet()).as("every route has an example").containsExactlyInAnyOrderElementsOf(examples.keySet());
        for (Map.Entry<String, String[]> route : routes.entrySet()) {
            String[] example = examples.get(route.getKey());
            String path = route.getValue()[1];
            if (!example[0].isEmpty()) {
                for (String pair : example[0].split("&", -1)) {
                    String[] param = pair.split("=", 2);
                    path = path.replace("{" + param[0] + "}", param[1]);
                }
            }
            assertThat(path).as(route.getKey()).doesNotContain("{");
            String answer = http.send(route.getValue()[0], endpoint + path + (example[1] == null ? "" : "?" + example[1]), example[2]);
            int status = Integer.parseInt(answer.substring(0, 3));
            if (otherwise.containsKey(route.getKey())) {
                assertThat(status).as(route.getKey() + " " + route.getValue()[0] + " " + path + ": " + answer).isIn(otherwise.get(route.getKey()));
            } else {
                assertThat(status).as(route.getKey() + " " + route.getValue()[0] + " " + path + ": " + answer).isBetween(200, 299);
            }
        }
    }
}
