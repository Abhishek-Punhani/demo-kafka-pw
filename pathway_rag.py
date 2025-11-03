import pathway as pw
from pathway.xpacks.llm import embedders, parsers, llms
from pathway.xpacks.llm.document_store import DocumentStore
from pathway.stdlib.indexing.nearest_neighbors import BruteForceKnnFactory
from pathway.xpacks.llm.splitters import TokenCountSplitter
import os
from dotenv import load_dotenv
load_dotenv()
GOOGLE_API_KEY = os.getenv("GOOGLE_API_KEY")
print("Using GOOGLE_API_KEY:", GOOGLE_API_KEY)
# Kafka settings
rdkafka_settings = {
    "bootstrap.servers": "localhost:9092",
    "security.protocol": "plaintext",
    "group.id": "pathway_rag",
    "auto.offset.reset": "earliest",
}


# Define schema for incoming news
class NewsSchema(pw.Schema):
    title: str
    content: str
    timestamp: float
    source: str


# Read from Kafka
news_stream = pw.io.kafka.read(
    rdkafka_settings,
    topic="financial_news",
    format="json",
    schema=NewsSchema,
    autocommit_duration_ms=1000
)
print("Connected to Kafka and reading financial_news topic.")
print(news_stream)  # Debug: print the news stream
# Embedder - with API key from .env
embedder = embedders.GeminiEmbedder(model="models/text-embedding-004",
                                    api_key=GOOGLE_API_KEY)

# Splitter, retriever, parser for DocumentStore
text_splitter = TokenCountSplitter(min_tokens=100, max_tokens=500,
                                   encoding_name="cl100k_base")
retriever_factory = BruteForceKnnFactory(embedder=embedder)
parser = parsers.UnstructuredParser()


# Function to create metadata dict
def make_metadata(title, content, timestamp, source):
    return {
        "title": title,
        "content": content,
        "timestamp": timestamp,
        "source": source
    }


docs = news_stream.select(
    data=pw.apply(lambda s: s.encode("utf-8"), pw.this.title + " " +
                  pw.this.content),
    _metadata=pw.apply(make_metadata, pw.this.title, pw.this.content,
                       pw.this.timestamp, pw.this.source)
)

# Create document store for indexing and retrieval
document_store = DocumentStore(
    docs=docs,
    retriever_factory=retriever_factory,
    parser=parser,
    splitter=text_splitter,
)

# HTTP server for queries
webserver = pw.io.http.PathwayWebserver(host="0.0.0.0", port=8000)


class QuerySchema(pw.Schema):
    query: str


queries, writer = pw.io.http.rest_connector(
    webserver=webserver,
    schema=QuerySchema,
    autocommit_duration_ms=50,
    delete_completed_queries=False,
)

# Format queries for retrieval
queries_formatted = queries.select(
    query=pw.this.query,
    k=5,
    metadata_filter=None,
    filepath_globpattern=None,
)

# Retrieve documents
retrieved = document_store.retrieve_query(queries_formatted)
retrieved = retrieved.select(docs=pw.this.result)

# Combine queries and retrieved docs
queries_context = queries_formatted + retrieved


# Function to build context from docs
def get_context(documents):
    content_list = []
    for doc in documents:
        content_list.append(str(doc["text"]))
    return " ".join(content_list)


@pw.udf
def build_prompts_udf(documents, query) -> str:
    context = get_context(documents)
    prompt = f"Context:\n{context}\n\nQuestion: {query}\nAnswer:"
    return prompt


# Build prompts
prompts = queries_context.select(
    prompts=build_prompts_udf(pw.this.docs, pw.this.query)
)

# LLM model
model = llms.LiteLLMChat(model="gemini/gemini-2.5-flash",
                         api_key=GOOGLE_API_KEY)


# Generate responses
responses = prompts.select(
    result=model(llms.prompt_chat_single_qa(pw.this.prompts)),
)

# Write responses back
writer(responses)

# Run the pipeline
if __name__ == "__main__":
    pw.run()
