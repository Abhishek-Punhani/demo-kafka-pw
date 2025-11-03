from fastapi import FastAPI
import requests

app = FastAPI()

PATHWAY_API = "http://localhost:8000"


@app.get("/ask")
def ask_question(query: str):
    try:
        resp = requests.post(PATHWAY_API, json={"query": query}, timeout=10)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        return {"error": str(e)}
