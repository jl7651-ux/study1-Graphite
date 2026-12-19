#!/usr/bin/env python3
"""Run the IEOR 4526 graph/sample/clean pipeline on local 2023 HN parquet."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.config import DATA_OUTPUT, DATA_PROCESSED, REPORTS
from src.pipeline import (
    build_comment_context,
    build_graph,
    check_component_consistency,
    check_single_parent,
    connected_components_report,
    export_human_eval_sheet,
    load_local_hn,
    propagate_depth,
    sample_comments,
    save_extract,
    write_json,
    _ensure_dirs,
)
from src.spark_utils import make_spark


def main() -> None:
    _ensure_dirs()
    spark = make_spark()
    print("loading local 2023 HN parquet")
    raw = load_local_hn(spark)
    n = raw.count()
    print(f"records={n}")
    raw.show(5, truncate=80)
    save_extract(raw)

    graph_src = spark.read.parquet(str(DATA_PROCESSED / "hn_2023_graph"))
    text_df = spark.read.parquet(str(DATA_PROCESSED / "hn_2023_text"))
    print(f"graph records={graph_src.count()}")

    graph, vertices, edges = build_graph(spark, graph_src)
    print(f"vertices={vertices.count()} edges={edges.count()}")
    check_single_parent(edges)
    print("parent check passed")

    cc, report = connected_components_report(graph, vertices)
    n_comp = report.count()
    print(f"connected components={n_comp}")
    report.write.mode("overwrite").parquet(str(DATA_OUTPUT / "component_report"))
    report.orderBy(report.n_vertices.desc()).show(15, truncate=60)

    tree = propagate_depth(spark, graph, vertices)
    print(f"tree vertices after depth filter={tree.count()}")
    check_component_consistency(tree, cc)
    print("component consistency check passed")
    tree.write.mode("overwrite").parquet(str(DATA_OUTPUT / "story_trees"))

    picked, sample = sample_comments(tree, vertices)
    picked.write.mode("overwrite").parquet(str(DATA_OUTPUT / "picked_stories"))
    sample.write.mode("overwrite").parquet(str(DATA_OUTPUT / "sample_comments"))
    print(f"picked stories={picked.count()} sample comments={sample.count()}")

    ctx = build_comment_context(spark, sample, text_df, vertices)
    ctx.write.mode("overwrite").parquet(str(DATA_OUTPUT / "comment_context"))
    print(f"comment context rows={ctx.count()}")
    ctx.groupBy("split").count().show()
    ctx.show(5, truncate=80)
    export_human_eval_sheet(ctx)

    summary = {
        "records": n,
        "vertices": vertices.count(),
        "edges": edges.count(),
        "components": n_comp,
        "tree_vertices": tree.count(),
        "picked_stories": picked.count(),
        "sample_comments": sample.count(),
        "comment_context": ctx.count(),
    }
    write_json(REPORTS / "pipeline_summary.json", summary)
    print(summary)
    spark.stop()


if __name__ == "__main__":
    main()
