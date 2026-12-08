#!/usr/bin/env python3
"""
Lekki Prometheus exporter (czysty Python stdlib, ~20 MB RAM) wystawiający metryki z:
- Logstash 9.5.7 (logstash-tier1:9600, logstash-tier2:9600)
- OpenSearch 3.10.1 (opensearch:9200 — klaster, Data Streamy, rozkład po bazie/kolektorze/Vectorze)
"""

import json
import os
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOGSTASH_TARGETS = [
    ("logstash-tier1", "http://logstash-tier1:9600/_node/stats"),
    ("logstash-tier2", "http://logstash-tier2:9600/_node/stats"),
]
OPENSEARCH_URL = os.environ.get("OPENSEARCH_URL", "http://opensearch:9200")


def fetch_json(url: str, payload: dict | None = None, timeout: float = 3.0) -> dict | None:
    try:
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
        else:
            req = urllib.request.Request(url)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def esc(val: str) -> str:
    return str(val).replace("\\", "\\\\").replace('"', '\\"')


def collect_metrics() -> str:
    lines: list[str] = []

    # --- 1. Logstash ---
    lines.append("# HELP logstash_up Whether Logstash monitoring API is reachable (1=up, 0=down)")
    lines.append("# TYPE logstash_up gauge")
    lines.append("# HELP logstash_jvm_heap_used_bytes Logstash JVM heap memory used")
    lines.append("# TYPE logstash_jvm_heap_used_bytes gauge")
    lines.append("# HELP logstash_jvm_non_heap_used_bytes Logstash JVM non-heap memory used")
    lines.append("# TYPE logstash_jvm_non_heap_used_bytes gauge")
    lines.append("# HELP logstash_jvm_total_used_bytes Logstash JVM heap + non-heap memory used")
    lines.append("# TYPE logstash_jvm_total_used_bytes gauge")
    lines.append("# HELP logstash_jvm_heap_max_bytes Logstash JVM heap memory max")
    lines.append("# TYPE logstash_jvm_heap_max_bytes gauge")
    lines.append("# HELP logstash_jvm_threads_live Logstash JVM live thread count")
    lines.append("# TYPE logstash_jvm_threads_live gauge")
    lines.append("# HELP logstash_jvm_gc_time_seconds_total Logstash cumulative GC time in seconds")
    lines.append("# TYPE logstash_jvm_gc_time_seconds_total counter")
    lines.append("# HELP logstash_process_cpu_percent Logstash process CPU percent")
    lines.append("# TYPE logstash_process_cpu_percent gauge")
    lines.append("# HELP logstash_process_cpu_seconds_total Logstash cumulative process CPU time in seconds")
    lines.append("# TYPE logstash_process_cpu_seconds_total counter")
    lines.append("# HELP logstash_pipeline_events_in_total Events received by Logstash pipeline")
    lines.append("# TYPE logstash_pipeline_events_in_total counter")
    lines.append("# HELP logstash_pipeline_events_out_total Events emitted by Logstash pipeline")
    lines.append("# TYPE logstash_pipeline_events_out_total counter")

    for name, url in LOGSTASH_TARGETS:
        stats = fetch_json(url)
        if not stats:
            lines.append(f'logstash_up{{instance="{esc(name)}"}} 0')
            continue

        lines.append(f'logstash_up{{instance="{esc(name)}"}} 1')
        jvm = stats.get("jvm", {})
        mem = jvm.get("mem", {})
        heap_used = mem.get("heap_used_in_bytes", 0)
        non_heap_used = mem.get("non_heap_used_in_bytes", 0)
        lines.append(f'logstash_jvm_heap_used_bytes{{instance="{esc(name)}"}} {heap_used}')
        lines.append(f'logstash_jvm_non_heap_used_bytes{{instance="{esc(name)}"}} {non_heap_used}')
        lines.append(f'logstash_jvm_total_used_bytes{{instance="{esc(name)}"}} {heap_used + non_heap_used}')
        lines.append(f'logstash_jvm_heap_max_bytes{{instance="{esc(name)}"}} {mem.get("heap_max_in_bytes", 0)}')
        lines.append(f'logstash_jvm_threads_live{{instance="{esc(name)}"}} {jvm.get("threads", {}).get("count", 0)}')
        gc_collectors = jvm.get("gc", {}).get("collectors", {})
        gc_ms = sum(c.get("collection_time_in_millis", 0) for c in gc_collectors.values())
        lines.append(f'logstash_jvm_gc_time_seconds_total{{instance="{esc(name)}"}} {gc_ms / 1000.0:.6f}')
        cpu_obj = stats.get("process", {}).get("cpu", {})
        lines.append(f'logstash_process_cpu_percent{{instance="{esc(name)}"}} {cpu_obj.get("percent", 0)}')
        lines.append(f'logstash_process_cpu_seconds_total{{instance="{esc(name)}"}} {cpu_obj.get("total_in_millis", 0) / 1000.0:.6f}')

        for pid, pdata in stats.get("pipelines", {}).items():
            ev = pdata.get("events", {})
            lines.append(f'logstash_pipeline_events_in_total{{instance="{esc(name)}",pipeline="{esc(pid)}"}} {ev.get("in", 0)}')
            lines.append(f'logstash_pipeline_events_out_total{{instance="{esc(name)}",pipeline="{esc(pid)}"}} {ev.get("out", 0)}')

    # --- 2. OpenSearch ---
    lines.append("# HELP opensearch_up Whether OpenSearch HTTP API is reachable")
    lines.append("# TYPE opensearch_up gauge")
    lines.append("# HELP opensearch_cluster_status Cluster health status (0=red, 1=yellow, 2=green)")
    lines.append("# TYPE opensearch_cluster_status gauge")
    lines.append("# HELP opensearch_active_shards Number of active shards")
    lines.append("# TYPE opensearch_active_shards gauge")
    lines.append("# HELP opensearch_jvm_heap_used_bytes OpenSearch JVM heap used bytes")
    lines.append("# TYPE opensearch_jvm_heap_used_bytes gauge")
    lines.append("# HELP opensearch_data_stream_docs_count Document count per OpenSearch Data Stream")
    lines.append("# TYPE opensearch_data_stream_docs_count gauge")
    lines.append("# HELP opensearch_data_stream_store_bytes Store size bytes per OpenSearch Data Stream")
    lines.append("# TYPE opensearch_data_stream_store_bytes gauge")
    lines.append("# HELP opensearch_data_stream_backing_indices Backing indices count per Data Stream")
    lines.append("# TYPE opensearch_data_stream_backing_indices gauge")
    lines.append("# HELP opensearch_source_db_docs_count Documents in OpenSearch grouped by Oracle PDB")
    lines.append("# TYPE opensearch_source_db_docs_count gauge")
    lines.append("# HELP opensearch_collector_docs_count Documents in OpenSearch grouped by collector instance")
    lines.append("# TYPE opensearch_collector_docs_count gauge")
    lines.append("# HELP opensearch_aggregator_node_docs_count Documents in OpenSearch grouped by Vector node")
    lines.append("# TYPE opensearch_aggregator_node_docs_count gauge")

    health = fetch_json(f"{OPENSEARCH_URL}/_cluster/health")
    if not health:
        lines.append("opensearch_up 0")
    else:
        lines.append("opensearch_up 1")
        st_map = {"red": 0, "yellow": 1, "green": 2}
        lines.append(f'opensearch_cluster_status {st_map.get(health.get("status", "red"), 0)}')
        lines.append(f'opensearch_active_shards {health.get("active_shards", 0)}')

        nodes = fetch_json(f"{OPENSEARCH_URL}/_nodes/stats/jvm")
        if nodes:
            heap_used = sum(
                n.get("jvm", {}).get("mem", {}).get("heap_used_in_bytes", 0)
                for n in nodes.get("nodes", {}).values()
            )
            lines.append(f"opensearch_jvm_heap_used_bytes {heap_used}")

        ds_info = fetch_json(f"{OPENSEARCH_URL}/_data_stream/logs-oracle.log4plsql-*")
        if ds_info:
            for ds in ds_info.get("data_streams", []):
                ds_name = ds["name"]
                backing = len(ds.get("indices", []))
                lines.append(f'opensearch_data_stream_backing_indices{{data_stream="{esc(ds_name)}"}} {backing}')
                ds_stats = fetch_json(f"{OPENSEARCH_URL}/{ds_name}/_stats/docs,store")
                if ds_stats:
                    tot = ds_stats.get("_all", {}).get("primaries", {})
                    docs = tot.get("docs", {}).get("count", 0)
                    store = tot.get("store", {}).get("size_in_bytes", 0)
                    lines.append(f'opensearch_data_stream_docs_count{{data_stream="{esc(ds_name)}"}} {docs}')
                    lines.append(f'opensearch_data_stream_store_bytes{{data_stream="{esc(ds_name)}"}} {store}')

        agg = fetch_json(
            f"{OPENSEARCH_URL}/logs-oracle.log4plsql-*/_search",
            payload={
                "size": 0,
                "aggs": {
                    "by_db": {"terms": {"field": "oracle.source_db", "size": 50}},
                    "by_collector": {"terms": {"field": "pipeline.collector_instance", "size": 20}},
                    "by_vector": {"terms": {"field": "pipeline.aggregator_node", "size": 20}},
                },
            },
        )
        if agg:
            aggs = agg.get("aggregations", {})
            for b in aggs.get("by_db", {}).get("buckets", []):
                lines.append(f'opensearch_source_db_docs_count{{source_db="{esc(b["key"])}"}} {b["doc_count"]}')
            for b in aggs.get("by_collector", {}).get("buckets", []):
                lines.append(f'opensearch_collector_docs_count{{collector="{esc(b["key"])}"}} {b["doc_count"]}')
            for b in aggs.get("by_vector", {}).get("buckets", []):
                lines.append(f'opensearch_aggregator_node_docs_count{{node="{esc(b["key"])}"}} {b["doc_count"]}')

    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            body = b'{"status":"ok"}\n'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/metrics":
            body = collect_metrics().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    port = int(os.environ.get("METRICS_PORT", "9105"))
    print(f"[metrics-bridge] Listening on :{port} (/metrics, /health)", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
