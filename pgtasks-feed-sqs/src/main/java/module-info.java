/** An Amazon SQS queue as a pgtasks feed. */
module io.github.khopland.pgtasks.feed.sqs {
    requires transitive io.github.khopland.pgtasks.feed;
    requires transitive software.amazon.awssdk.services.sqs;
    requires software.amazon.awssdk.core;
    requires software.amazon.awssdk.awscore;
    requires org.jspecify;

    exports io.github.khopland.pgtasks.feed.sqs;
}
