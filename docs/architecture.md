
## 3.2 `docs\architecture.md`
Write a simple architecture diagram + flow (we’ll refine later). For now:

```markdown
# Architecture

Producer (Python) -> Redpanda topic `transactions`
-> Spark Structured Streaming job:
   - parse JSON
   - watermark + 1-min windows
   - per-user window features
   - load model from MLflow
   - score events
-> output to console (demo)
