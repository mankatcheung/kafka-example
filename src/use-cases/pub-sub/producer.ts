import { kafka, log } from "../../kafka-client";

export interface NewsArticle {
  id: string;
  title: string;
  category: string;
  author: string;
  publishedAt: string;
}

const TOPIC = "news-articles";

const articles: NewsArticle[] = [
  { id: "1", title: "TypeScript 6 Released", category: "tech", author: "Alice", publishedAt: new Date().toISOString() },
  { id: "2", title: "World Cup Final Results", category: "sports", author: "Bob", publishedAt: new Date().toISOString() },
  { id: "3", title: "Climate Summit Outcomes", category: "world", author: "Carol", publishedAt: new Date().toISOString() },
  { id: "4", title: "AI Surpasses Human Benchmark", category: "tech", author: "Dave", publishedAt: new Date().toISOString() },
  { id: "5", title: "Olympics Record Broken", category: "sports", author: "Eve", publishedAt: new Date().toISOString() },
];

export async function runProducer(): Promise<void> {
  const producer = kafka.producer();
  await producer.connect();
  log("PRODUCER", `Publishing ${articles.length} news articles to "${TOPIC}"`);

  for (const article of articles) {
    await producer.send({
      topic: TOPIC,
      messages: [{ key: article.category, value: JSON.stringify(article) }],
    });
    log("PRODUCER", `  Sent [${article.category}] "${article.title}"`);
  }

  await producer.disconnect();
  log("PRODUCER", "Done.");
}
