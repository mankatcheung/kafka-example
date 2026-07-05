import { kafka, log, sleep } from "../../kafka-client";
import type { NewsArticle } from "./producer";

const TOPIC = "news-articles";

/**
 * Two independent consumer groups demonstrate fan-out: every group receives
 * every message regardless of what the other group does.
 */
export async function runConsumers(): Promise<void> {
  const emailConsumer = kafka.consumer({ groupId: "email-notifier" });
  const analyticsConsumer = kafka.consumer({ groupId: "analytics-service" });

  await Promise.all([emailConsumer.connect(), analyticsConsumer.connect()]);
  await Promise.all([
    emailConsumer.subscribe({ topic: TOPIC, fromBeginning: true }),
    analyticsConsumer.subscribe({ topic: TOPIC, fromBeginning: true }),
  ]);

  const received = { email: 0, analytics: 0 };
  const expected = 5;

  await emailConsumer.run({
    eachMessage: async ({ message }) => {
      const article = JSON.parse(message.value!.toString()) as NewsArticle;
      log("EMAIL   ", `  Sending email alert for: "${article.title}" (${article.category})`);
      received.email++;
    },
  });

  await analyticsConsumer.run({
    eachMessage: async ({ message }) => {
      const article = JSON.parse(message.value!.toString()) as NewsArticle;
      log("ANALYTICS", `  Tracking page view event for article id=${article.id}`);
      received.analytics++;
    },
  });

  // Wait until both groups have processed all messages
  while (received.email < expected || received.analytics < expected) {
    await sleep(200);
  }

  await Promise.all([emailConsumer.disconnect(), analyticsConsumer.disconnect()]);
  log("CONSUMERS", `Done. email=${received.email} analytics=${received.analytics}`);
}
