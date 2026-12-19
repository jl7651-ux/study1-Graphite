"""Local/GCP-equivalent Hacker News GraphFrames pipeline for IEOR 4526."""

from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType

from src.clean import clean_text
from src.config import (
    DATA_OUTPUT,
    DATA_PROCESSED,
    DATA_RAW,
    DROP_DAY,
    EVAL_SAMPLE_SIZE,
    MAX_COMMENTS_PER_STORY,
    MAX_DEPTH,
    MAX_USED_COMMENTS,
    MIN_COMMENT_CHARS,
    MIN_DESCENDANTS,
    RANDOM_SEED,
    REPORTS,
    YEAR_END,
    YEAR_START,
)


TYPE_MAP = {1: "story", 2: "comment", 3: "job", 4: "poll", 5: "pollopt"}


def _ensure_dirs() -> None:
    DATA_PROCESSED.mkdir(parents=True, exist_ok=True)
    DATA_OUTPUT.mkdir(parents=True, exist_ok=True)
    REPORTS.mkdir(parents=True, exist_ok=True)


def load_local_hn(spark: SparkSession, raw_dir: Path = DATA_RAW) -> DataFrame:
    files = sorted(str(p) for p in Path(raw_dir).glob("2023-*.parquet"))
    if not files:
        raise FileNotFoundError(f"No 2023 parquet files in {raw_dir}")
    raw = spark.read.parquet(*files)
    type_map = F.create_map(
        *[F.lit(x) for kv in TYPE_MAP.items() for x in kv]
    )
    df = (
        raw.select(
            F.col("id").cast("long").alias("id"),
            type_map[F.col("type")].alias("type"),
            F.when(F.col("parent") == 0, F.lit(None))
            .otherwise(F.col("parent").cast("long"))
            .alias("parent"),
            F.col("time").alias("timestamp"),
            F.when(F.col("title") == "", F.lit(None)).otherwise(F.col("title")).alias("title"),
            F.when(F.col("url") == "", F.lit(None)).otherwise(F.col("url")).alias("url"),
            F.when(F.col("text") == "", F.lit(None)).otherwise(F.col("text")).alias("text"),
            F.col("descendants").cast("int").alias("descendants"),
            (F.col("dead") == 1).alias("dead"),
            (F.col("deleted") == 1).alias("deleted"),
        )
        .filter(F.col("type").isin("story", "comment"))
        .filter(
            (F.col("timestamp") >= F.lit(YEAR_START))
            & (F.col("timestamp") < F.lit(YEAR_END))
        )
    )
    return df


def save_extract(df: DataFrame) -> None:
    graph_cols = [
        "id",
        "type",
        "parent",
        "timestamp",
        "title",
        "url",
        "descendants",
        "dead",
        "deleted",
    ]
    df.select(*graph_cols).write.mode("overwrite").parquet(
        str(DATA_PROCESSED / "hn_2023_graph")
    )
    df.select("id", "type", "text").write.mode("overwrite").parquet(
        str(DATA_PROCESSED / "hn_2023_text")
    )


def build_graph(spark: SparkSession, vertices_src: DataFrame):
    from graphframes import GraphFrame

    vertices = vertices_src.select(
        "id",
        "type",
        "parent",
        "timestamp",
        "title",
        "url",
        "descendants",
        "dead",
        "deleted",
    )
    edges_raw = vertices.filter(F.col("parent").isNotNull()).select(
        F.col("parent").alias("src"),
        F.col("id").alias("dst"),
    )
    vertex_ids = vertices.select(F.col("id").alias("src"))
    edges = edges_raw.join(vertex_ids, on="src", how="inner")
    graph = GraphFrame(vertices, edges)
    return graph, vertices, edges


def check_single_parent(edges: DataFrame) -> int:
    multi = edges.groupBy("dst").count().filter(F.col("count") > 1)
    n = multi.count()
    if n:
        multi.show(20, truncate=False)
        raise RuntimeError(f"{n} vertices have more than one parent")
    return n


def connected_components_report(graph, vertices: DataFrame) -> DataFrame:
    cc = graph.connectedComponents()
    sizes = cc.groupBy("component").agg(F.count("*").alias("n_vertices"))
    stories = vertices.filter(F.col("type") == "story").select(
        F.col("id").alias("story_id"),
        F.col("title").alias("story_title"),
    )
    labeled = (
        cc.join(sizes, on="component", how="left")
        .join(stories, cc.id == stories.story_id, how="left")
        .select(
            F.coalesce(F.col("story_id"), F.col("id")).alias("id"),
            F.when(F.col("type") == "story", F.col("story_title"))
            .otherwise(F.lit(None))
            .alias("title"),
            "n_vertices",
            "component",
            "type",
        )
    )
    # One row per component: prefer the story vertex when present.
    w = Window.partitionBy("component").orderBy(
        F.when(F.col("type") == "story", F.lit(0)).otherwise(F.lit(1)),
        F.col("id"),
    )
    report = (
        labeled.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .select(
            F.col("id").alias("story_id"),
            "title",
            "n_vertices",
            "component",
        )
    )
    return cc, report


def propagate_depth(spark: SparkSession, graph, vertices: DataFrame) -> DataFrame:
    from graphframes.lib import AggregateMessages as AM

    labeled = vertices.select(
        "id",
        "type",
        "parent",
        "timestamp",
        "title",
        "url",
        "descendants",
        "dead",
        "deleted",
        F.when(F.col("type") == "story", F.col("id")).otherwise(F.lit(None)).alias("story_id"),
        F.when(F.col("type") == "story", F.lit(0)).otherwise(F.lit(None)).cast("int").alias("depth"),
    )
    g = graph.__class__(labeled, graph.edges)
    n_iter = MAX_DEPTH + 1
    for i in range(n_iter):
        # Send (story_id, depth) from labeled vertices along outgoing edges.
        send = F.when(
            AM.src["depth"].isNotNull(),
            F.struct(
                AM.src["story_id"].alias("story_id"),
                (AM.src["depth"] + F.lit(1)).alias("depth"),
            ),
        )
        agg = g.aggregateMessages(
            aggCol=[F.first("msg").alias("msg")],
            sendToDst=[send.alias("msg")],
        )
        updated = (
            g.vertices.join(agg, on="id", how="left")
            .withColumn(
                "story_id",
                F.when(F.col("depth").isNotNull(), F.col("story_id")).otherwise(
                    F.col("msg.story_id")
                ),
            )
            .withColumn(
                "depth",
                F.when(F.col("depth").isNotNull(), F.col("depth")).otherwise(
                    F.col("msg.depth")
                ),
            )
            .drop("msg")
        )
        n_labeled = updated.filter(F.col("depth").isNotNull()).count()
        print(f"iteration {i + 1}/{n_iter}: labeled vertices = {n_labeled}")
        try:
            agg.unpersist()
        except Exception:
            pass
        g = graph.__class__(updated, graph.edges)
    kept = g.vertices.filter(F.col("depth").isNotNull() & (F.col("depth") <= MAX_DEPTH))
    return kept


def check_component_consistency(tree: DataFrame, cc: DataFrame) -> int:
    comments = tree.filter(F.col("type") == "comment").select(
        F.col("id").alias("comment_id"), "story_id"
    )
    cc_ids = cc.select(F.col("id"), F.col("component"))
    joined = (
        comments.join(cc_ids, comments.comment_id == cc_ids.id, how="left")
        .withColumnRenamed("component", "comment_component")
        .drop("id")
        .join(
            cc_ids.withColumnRenamed("id", "sid").withColumnRenamed(
                "component", "story_component"
            ),
            F.col("story_id") == F.col("sid"),
            how="left",
        )
    )
    mismatches = joined.filter(
        F.col("comment_component").isNull()
        | F.col("story_component").isNull()
        | (F.col("comment_component") != F.col("story_component"))
    ).count()
    if mismatches:
        raise RuntimeError(f"{mismatches} comments have a story_id in a different component")
    return mismatches


def sample_comments(tree: DataFrame, vertices: DataFrame) -> tuple[DataFrame, DataFrame]:
    comments = tree.filter(F.col("type") == "comment")
    counts = comments.groupBy("story_id").agg(F.count("*").alias("n_comments"))
    counts = counts.withColumn(
        "used",
        F.least(F.col("n_comments"), F.lit(MAX_COMMENTS_PER_STORY)),
    )
    stories = vertices.filter(F.col("type") == "story")
    eligible = (
        stories.filter(F.col("descendants") >= MIN_DESCENDANTS)
        .filter(F.to_date("timestamp") != F.lit(DROP_DAY))
        .select(
            F.col("id").alias("story_id"),
            "title",
            "url",
            "timestamp",
            "descendants",
        )
        .join(counts, on="story_id", how="inner")
    )
    pdf = eligible.toPandas()
    pdf = pdf.sample(frac=1.0, random_state=RANDOM_SEED).reset_index(drop=True)
    picked_rows = []
    running = 0
    for row in pdf.itertuples(index=False):
        nxt = running + int(row.used)
        if nxt > MAX_USED_COMMENTS:
            break
        picked_rows.append(row)
        running = nxt
    picked_pdf = pd.DataFrame(picked_rows)
    print(f"picked stories={len(picked_pdf)} used_sum={running}")
    spark = tree.sparkSession
    picked = spark.createDataFrame(picked_pdf)
    picked_ids = picked.select("story_id")

    comment_pdf = (
        comments.join(picked_ids, on="story_id", how="inner")
        .select("id", "story_id", "parent", "depth", "timestamp")
        .toPandas()
    )
    selected_ids = _bfs_pick(comment_pdf)
    print(f"BFS selected comments={len(selected_ids)}")
    if len(selected_ids) >= MAX_USED_COMMENTS:
        raise RuntimeError("sampled comments should be < 20000")
    selected = spark.createDataFrame(
        pd.DataFrame({"id": selected_ids})
    )
    sample = comments.join(selected, on="id", how="inner")
    return picked, sample


def _bfs_pick(comment_pdf: pd.DataFrame) -> list[int]:
    selected: list[int] = []
    for story_id, group in comment_pdf.groupby("story_id"):
        children: dict[int, list[int]] = {}
        depth = {}
        parent = {}
        for row in group.itertuples(index=False):
            parent[int(row.id)] = int(row.parent) if pd.notna(row.parent) else None
            depth[int(row.id)] = int(row.depth)
            children.setdefault(int(row.parent), []).append(int(row.id))
        for k in children:
            children[k].sort()
        queue = list(children.get(int(story_id), []))
        taken = 0
        seen = set()
        while queue and taken < MAX_COMMENTS_PER_STORY:
            cid = queue.pop(0)
            if cid in seen:
                continue
            seen.add(cid)
            selected.append(cid)
            taken += 1
            queue.extend(children.get(cid, []))
    return selected


def _domain(url):
    if not url:
        return None
    try:
        host = urlparse(url).netloc.lower()
        return host[4:] if host.startswith("www.") else host or None
    except Exception:
        return None


def build_comment_context(
    spark: SparkSession,
    sample: DataFrame,
    text_df: DataFrame,
    vertices: DataFrame,
) -> DataFrame:
    clean_udf = F.udf(clean_text, StringType())
    domain_udf = F.udf(_domain, StringType())
    comment_txt = text_df.filter(F.col("type") == "comment").select(
        F.col("id").alias("cid"), F.col("text").alias("c_text")
    )
    parent_txt = text_df.filter(F.col("type") == "comment").select(
        F.col("id").alias("pid2"), F.col("text").alias("p_text")
    )
    story_info = vertices.filter(F.col("type") == "story").select(
        F.col("id").alias("s_id"),
        F.col("title").alias("story_title"),
        domain_udf("url").alias("domain"),
    )
    ctx = (
        sample.join(comment_txt, sample.id == comment_txt.cid, how="left")
        .join(parent_txt, sample.parent == parent_txt.pid2, how="left")
        .join(story_info, sample.story_id == story_info.s_id, how="left")
        .withColumn("comment_text", clean_udf("c_text"))
        .withColumn(
            "parent_text",
            F.when(F.col("depth") == 1, F.lit(None).cast("string")).otherwise(
                F.coalesce(clean_udf("p_text"), F.lit("[parent comment unavailable]"))
            ),
        )
        .filter(F.length("comment_text") >= MIN_COMMENT_CHARS)
        .withColumnRenamed("id", "comment_id")
    )
    # Assignment appendix includes a split column; define eval/coding split here.
    ctx = ctx.withColumn(
        "split",
        F.when(F.rand(RANDOM_SEED) < 0.2, F.lit("eval")).otherwise(F.lit("code")),
    )
    return ctx.select(
        "comment_id",
        "story_id",
        "depth",
        "split",
        "story_title",
        "domain",
        "parent_text",
        "comment_text",
        "parent",
        "timestamp",
    )


def export_human_eval_sheet(ctx: DataFrame) -> Path:
    eval_df = ctx.filter(F.col("split") == "eval")
    n_eval = eval_df.count()
    take = min(EVAL_SAMPLE_SIZE, n_eval)
    pdf = (
        eval_df.orderBy(F.rand(RANDOM_SEED))
        .limit(take)
        .toPandas()
        .sort_values("comment_id")
    )
    pdf["human_tone"] = ""
    pdf["human_stance"] = ""
    pdf["human_notes"] = ""
    out = DATA_OUTPUT / "human_eval_200.csv"
    pdf.to_csv(out, index=False)
    print(f"wrote {len(pdf)} unlabeled eval comments to {out} (eval pool={n_eval})")
    return out


def write_json(path: Path, payload) -> None:
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
