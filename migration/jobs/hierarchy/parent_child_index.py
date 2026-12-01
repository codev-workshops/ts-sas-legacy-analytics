"""Programs/Parent-Child-Index.sas -> PySpark.

The SAS walks each account up to its root with `SET source KEY=acct / UNIQUE`
inside a DO WHILE (a per-row index lookup loop). Spark has no row-at-a-time
keyed read, so the walk becomes an iterative broadcast self-join: every pass
replaces each row's current ancestor with its parent until all reach a root
(at most depth passes; a cycle raises). Lev1-LevN arrays become column-list
comprehensions sized by the data's max depth (&max_hier), and the
`lev{i}=lev{i-1}` fill-down is a coalesce chain. Lev_Id/Name_Id (`x+1` sum
statements) are row_number() over the source's input order.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from migration.utils.summary import proc_summary

SOURCE_V1 = [("A1", None, 10), ("A2", "A1", 20), ("A3", "A2", 30), ("A4", "A2", 20), ("A5", "A1", 10),
             ("A6", "A5", 10), ("A7", None, 10), ("A8", "A7", 20), ("A9", "A7", 30), ("A10", "A9", 20)]
SOURCE_V2 = SOURCE_V1 + [("A11", "A4", 5), ("A12", "A9", 5), ("A13", "A11", 5), ("A14", "A12", 5)]
ACCT_NAMES = [("A1", "IBM Australia"), ("A2", "New South Wales"), ("A3", "Newcastle"), ("A4", "Sydney"),
              ("A5", "Victoria"), ("A6", "Melbourne"), ("A7", "HP India"), ("A8", "Chennai"),
              ("A9", "New Delhi"), ("A10", "Roganjosh"), ("A11", "CBD"), ("A12", "Vindaloo"),
              ("A13", "Pitt St. Branch"), ("A14", "Korma")]


class HierarchyError(ValueError):
    pass


def source_df(spark: SparkSession, rows) -> DataFrame:
    df = spark.createDataFrame([(i, a, p, float(m)) for i, (a, p, m) in enumerate(rows)],
                               "_ord long, acct string, parent string, amount double")
    dups = df.groupBy("acct").count().where("count > 1").limit(1).collect()
    if dups:  # index=(acct) + KEY=/UNIQUE assumes one row per account
        raise HierarchyError(f"duplicate acct {dups[0]['acct']}")
    return df


def ancestry(source: DataFrame) -> DataFrame:
    """Per account: path (root first) as array, plus toplevel."""
    links = F.broadcast(source.select(F.col("acct").alias("_a"), F.col("parent").alias("_p")))
    cur = source.select("_ord", "acct", "parent", "amount", F.array("acct").alias("path"),
                        F.col("parent").alias("_next"))
    limit = source.count() + 1
    for _ in range(limit):
        if cur.where(F.col("_next").isNotNull()).limit(1).count() == 0:
            break
        cur = cur.join(links, cur["_next"] == links["_a"], "left")
        orphan = cur.where(F.col("_next").isNotNull() & F.col("_a").isNull()).select("acct", "_next").limit(1).collect()
        if orphan:  # SAS: failed KEY= leaves parent set, so the DO WHILE never ends
            raise HierarchyError(f"acct {orphan[0]['acct']}: parent {orphan[0]['_next']} not in source")
        cur = (cur
               .withColumn("path", F.when(F.col("_next").isNotNull(), F.concat(F.array("_next"), "path"))
                           .otherwise(F.col("path")))
               .withColumn("_next", F.when(F.col("_next").isNotNull(), F.col("_p")))
               .drop("_a", "_p")
               .localCheckpoint(eager=True))
    else:
        raise HierarchyError("cycle in parent/child links")
    return cur.withColumn("toplevel", F.col("path")[0]).drop("_next")


def option1(anc: DataFrame) -> DataFrame:
    return anc.orderBy("_ord").select("acct", "parent", "amount", "toplevel")


def option2(anc: DataFrame) -> DataFrame:
    return anc.orderBy("_ord").select("_ord", "acct", "parent", "amount",
                                      F.concat_ws("|", "path").alias("hier"))


def max_hier(opt2: DataFrame) -> int:
    return opt2.select(F.max(F.size(F.split("hier", r"\|")))).first()[0]


def lev_cols(n: int, prefix: str = "Lev") -> list[str]:
    return [f"{prefix}{i}" for i in range(1, n + 1)]


def _fill_down(parts, n: int):
    """lev{i}=scan(hier,i); if missing(lev{i}) then lev{i}=lev{i-1}."""
    out = []
    for i in range(n):
        c = F.element_at(parts, i + 1) if i else parts[0]
        c = F.when(F.size(parts) >= i + 1, c)
        out.append(c if i == 0 else F.coalesce(c, out[-1]))
    return out


def dim_acct(opt2: DataFrame, n: int) -> DataFrame:
    parts = F.split("hier", r"\|")
    levs = _fill_down(parts, n)
    return opt2.orderBy("_ord").select(*[c.alias(nm) for c, nm in zip(levs, lev_cols(n))], "acct", "_ord")


def sum1(opt1: DataFrame) -> DataFrame:
    return proc_summary(opt1, ["toplevel"], ["amount"], nway=True)


def sum2(dim: DataFrame, opt2: DataFrame, n: int) -> DataFrame:
    joined = dim.drop("_ord").join(opt2.select("acct", "amount"), "acct", "inner")
    return proc_summary(joined, lev_cols(n), ["amount"], types=[[c] for c in lev_cols(n)] + [[]])


def run_code(spark: SparkSession, rows) -> dict[str, DataFrame]:
    """%code: option1/sum1/option2/max_hier/dim_acct/sum2 for a source version."""
    src = source_df(spark, rows)
    anc = ancestry(src).localCheckpoint(eager=True)
    o1, o2 = option1(anc), option2(anc)
    n = max_hier(o2)
    dim = dim_acct(o2, n)
    return {"option1": o1, "sum1": sum1(o1), "option2": o2.drop("_ord"), "dim_acct": dim.drop("_ord"),
            "sum2": sum2(dim, o2, n), "max_hier": n, "_option2": o2}


def dimensional_model(spark: SparkSession, o2: DataFrame, n: int) -> dict[str, DataFrame]:
    """Snowflake: names dimension, numeric Lev_Id hierarchy, name view, fact, sum3."""
    names = spark.createDataFrame([(i + 1.0, a, nm) for i, (a, nm) in enumerate(ACCT_NAMES)],
                                  "Name_Id double, Acct string, Acct_Name string")
    nid = {r["Acct"]: r["Name_Id"] for r in names.collect()}
    m = F.create_map(*[x for a, i in nid.items() for x in (F.lit(a), F.lit(i))])
    parts = F.transform(F.split("hier", r"\|"), lambda a: m[a])
    w = Window.orderBy("_ord")
    dim = o2.select(F.row_number().over(w).cast("double").alias("Lev_Id"),
                    *[c.alias(nm) for c, nm in zip(_fill_down(parts, n), lev_cols(n))],
                    F.col("acct").alias("Acct"))
    nm_map = F.create_map(*[x for r in names.collect() for x in (F.lit(r["Name_Id"]), F.lit(r["Acct_Name"]))])
    v_dim = dim.select("Lev_Id", *[F.coalesce(nm_map[F.col(c)], F.lit(None)).alias(f"Name{i}")
                                   for i, c in enumerate(lev_cols(n), 1)])
    fact = (o2.join(F.broadcast(dim.select(F.col("Acct").alias("acct"), "Lev_Id")), "acct", "left")
            .orderBy("_ord").select("Lev_Id", "amount"))
    v_fact = fact.join(v_dim, "Lev_Id", "left").select(*lev_cols(n, "Name"), "amount")
    s3 = proc_summary(v_fact, lev_cols(n, "Name"), ["amount"], types=[[c] for c in lev_cols(n, "Name")] + [[]])
    return {"dim_acct_names": names, "dim_acct2": dim, "v_dim_acct": v_dim, "fact_stores": fact, "sum3": s3}


def run(spark: SparkSession, settings=None, write: bool = False) -> dict[str, DataFrame]:
    out = {f"{k}_v1": v for k, v in run_code(spark, SOURCE_V1).items()}
    v2 = run_code(spark, SOURCE_V2)
    out.update({f"{k}_v2": v for k, v in v2.items()})
    out.update(dimensional_model(spark, v2["_option2"], v2["max_hier"]))
    if write and settings is not None:
        from migration.config.sources import write_table
        for k, df in out.items():
            if isinstance(df, DataFrame) and not k.startswith("_option2"):
                write_table(df, settings, f"CURATED.PCI_{k.upper()}")
    return out
