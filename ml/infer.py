import json
import sys
import numpy as np
import pandas as pd
import xgboost as xgb

VALID_BATCH = [16, 32, 64, 128, 256]
VALID_PIPE = [1, 2, 4, 8, 16]


def predict(payload: dict) -> dict:
    with open("ml/models/feature_columns.json", "r") as f:
        feature_cols = json.load(f)

    avg_val = float(payload.get("avg_value_size", 1024))
    threads = float(payload.get("client_threads", 4))
    rep_lat = float(payload.get("replication_latency", 10.0))
    lag = float(payload.get("follower_lag", 0.0))
    rtt = float(payload.get("network_rtt", 2.0))
    cpu = float(payload.get("cpu_utilization", 0.35))
    mem = float(payload.get("memory_utilization", 0.40))
    w_type = str(payload.get("workload_type", "A")).upper()

    row = {col: 0.0 for col in feature_cols}
    row["avg_value_size"] = avg_val
    row["client_threads"] = threads
    row["replication_latency"] = rep_lat
    row["follower_lag"] = lag
    row["network_rtt"] = rtt
    row["cpu_utilization"] = cpu
    row["memory_utilization"] = mem
    row["bytes_per_thread"] = avg_val / (threads + 1e-5)
    row["latency_ratio"] = rep_lat / (rtt + 0.1)
    row["load_pressure"] = threads * cpu
    row["lag_per_thread"] = lag / (threads + 1e-5)

    w_col = f"workload_type_{w_type}"
    if w_col in row:
        row[w_col] = 1.0

    X = pd.DataFrame([row])[feature_cols]

    batch_clf = xgb.XGBClassifier()
    batch_clf.load_model("ml/models/batch_size_clf.json")
    batch_idx = int(batch_clf.predict(X)[0])

    pipe_clf = xgb.XGBClassifier()
    pipe_clf.load_model("ml/models/pipeline_depth_clf.json")
    pipe_idx = int(pipe_clf.predict(X)[0])

    return {
        "batch_size": VALID_BATCH[batch_idx],
        "pipeline_depth": VALID_PIPE[pipe_idx],
    }


if __name__ == "__main__":
    raw = sys.stdin.read().strip()
    data = json.loads(raw) if raw else {}
    print(json.dumps(predict(data)))