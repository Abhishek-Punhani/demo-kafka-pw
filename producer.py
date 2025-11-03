from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


# Simulate financial news
def fetch_financial_news():
    titles = [
        "Tesla Q4 Earnings Beat Expectations",
        "Apple Announces New iPhone Model",
        "Microsoft Reports Strong Cloud Growth",
        "Amazon Expands into New Markets",
        "Google Invests in AI Technology"
    ]
    contents = [
        "Tesla reported Q4 revenue of $25.2B, up 6% YoY...",
        "Apple unveiled the latest iPhone with advanced features...",
        "Microsoft's Azure cloud services saw significant growth...",
        "Amazon is entering the healthcare sector...",
        "Google is pouring billions into AI research..."
    ]
    idx = random.randint(0, len(titles)-1)
    return {
        "title": titles[idx],
        "content": contents[idx],
        "timestamp": time.time(),
        "source": "Mock Reuters"
    }


while True:
    news = fetch_financial_news()
    producer.send('financial_news', value=news)
    print(f"Published: {news['title']}")
    time.sleep(5)  # Publish every 5 seconds
