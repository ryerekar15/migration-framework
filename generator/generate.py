"""Synthetic data generator for the asset migration pipeline.

Makes the parks_assets dataset: reference data, a park and address pre-load,
locations (playgrounds, playspaces), assets (apparatus, components) and their
specs, with known defects planted on purpose and written to answer files.

    python generator/generate.py --dataset parks_assets --scale 1 --seed 42 --out data/

Every value comes from a hash of (seed, object, key), never from a running
random stream, so the output is identical on every run and on any number of
Spark workers. That is what lets the same script make scale 1 on a laptop and
scale 50 or 300 in a Glue job (--out s3://bucket/).

Extracts made: ext_001 (full snapshot with defects) and ext_002 (corrected
rows only). ext_003 and ext_004 are left for later (see EXTRACTS_LATER).
"""
import argparse
import json
import os
import sys

from faker import Faker
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SITE_ID = "CITY01"
DATASET = "parks_assets"
EXTRACT_DATES = {"ext_001": "2026-11-02", "ext_002": "2026-11-16"}
EXTRACTS_LATER = ["ext_003", "ext_004"]  # in the blueprint, not built yet

# Sizes at scale 1. Every count is multiplied by --scale.
BASE = {"parks": 700, "playgrounds": 1000, "addresses": 3000}
INACTIVE_ADDRESS_SHARE = 0.05
DESCRIPTION_MAX = 100  # longer descriptions break R-GEN-03

# Default defect rates (share of rows of that object).
RECORD_DEFECTS = {
    "location_playground": [("parent_missing", 0.001), ("inactive_address", 0.005),
                            ("required_empty", 0.002), ("duplicate_key", 0.0005),
                            ("too_long", 0.0005)],
    "location_playspace": [("parent_missing", 0.001), ("inactive_address", 0.005),
                           ("required_empty", 0.002), ("duplicate_key", 0.0005),
                           ("too_long", 0.0005)],
    "asset_play_apparatus": [("location_missing", 0.001), ("inactive_address", 0.005),
                             ("required_empty", 0.002), ("duplicate_key", 0.0005),
                             ("too_long", 0.0005)],
    "asset_play_component": [("location_missing", 0.001), ("parent_asset_missing", 0.001),
                             ("inactive_address", 0.005), ("required_empty", 0.002),
                             ("duplicate_key", 0.0005), ("too_long", 0.0005)],
}
SPEC_COSMETIC = 0.02        # trailing spaces and old values: must load fine
SPEC_OUT_OF_DOMAIN = 0.003  # share of spec rows whose attribute has a domain
SPEC_ATTR_NOT_IN_CLASS = 0.001
MIN_PER_TYPE = 3            # record defects: at least this many of each type per object
FIX_SHARE = 0.8             # ext_002 fixes this share of fixable DATA defects
CORRECTION_SHARE = 0.002    # ext_002 changes this share of loaded records (UPDATEs)

# defect type -> (rule for locations, rule for assets, category)
RULES = {
    "parent_missing": ("R-LOC-02", None, "DATA"),
    "location_missing": (None, "R-AST-01", "DATA"),
    "parent_asset_missing": (None, "R-AST-02", "DATA"),
    "inactive_address": ("R-LOC-03", "R-AST-03", "LOAD"),
    "required_empty": ("R-GEN-01", "R-GEN-01", "DATA"),
    "duplicate_key": ("R-GEN-02", "R-GEN-02", "DATA"),
    "too_long": ("R-GEN-03", "R-GEN-03", "DATA"),
}

# Status values as the legacy system sends them. After status_map, the six
# legacy values become NOT OPERATING, so about 14% of locations end up there.
STATUS_CUTS = [(0.82, "OPERATING"), (0.84, "PLANNED"), (0.86, "UNDER CONSTRUCTION"),
               (0.91, "NOT OPERATING"), (0.925, "DECOMMISSIONED"), (0.94, "BROKEN"),
               (0.955, "INACTIVE"), (0.97, "INVALID"), (0.985, "MISSING"), (1.01, "SEALED")]

# ---- reference data -------------------------------------------------------
DOMAINS = {
    "YESNO": ["YES", "NO"],
    "SURFACE": ["Engineered Wood Fibre", "Rubber - Rainbow Turf", "Poured-in-Place Rubber",
                "Sand", "Pea Gravel", "Artificial Turf"],
    "SHADE": ["FULL", "PARTIAL", "NONE"],
    "AGE_GROUP": ["2-5", "5-12", "ALL AGES"],
    "CONDITION": ["GOOD", "FAIR", "POOR"],
    "ZONE": ["NORTH", "SOUTH", "EAST", "WEST", "CENTRAL"],
    "MATERIAL": ["STEEL", "ALUMINUM", "WOOD", "HDPE PLASTIC", "ROPE", "RUBBER"],
    "COLOUR": ["GREEN", "BLUE", "RED", "YELLOW", "BROWN", "GREY"],
    "APPARATUS_TYPE": ["SWING", "SLIDE", "CLIMBER", "SPRING RIDER", "PLAY DECK",
                       "SEESAW", "SPINNER", "PLAY PANEL"],
    "COMPONENT_TYPE": ["BELT SEAT", "TODDLER SEAT", "CHAIN", "SLIDE BED", "ROOF",
                       "BARRIER", "HANDHOLD", "SPRING", "DECK PANEL", "LADDER"],
    "MANUFACTURER": None,  # filled from Faker at run time
}
# attr_id -> (description, data_type, domain_id or None, low, high)
ATTRIBUTES = {
    "WARD": ("Ward number", "NUMERIC", None, 1, 25),
    "AREA_M2": ("Area in square metres", "NUMERIC", None, 80, 3000),
    "SURFACE_TYPE": ("Safety surface type", "ALN", "SURFACE", None, None),
    "ACCESSIBLE": ("Accessible design", "ALN", "YESNO", None, None),
    "SHADE": ("Shade cover", "ALN", "SHADE", None, None),
    "FENCED": ("Fenced", "ALN", "YESNO", None, None),
    "AGE_GROUP": ("Age group", "ALN", "AGE_GROUP", None, None),
    "LIGHTING": ("Lighting", "ALN", "YESNO", None, None),
    "WASHROOM_NEARBY": ("Washroom within 100 m", "ALN", "YESNO", None, None),
    "WATER_PLAY": ("Water play feature", "ALN", "YESNO", None, None),
    "INSTALL_YEAR": ("Year installed", "NUMERIC", None, 1985, 2025),
    "CONDITION": ("Condition rating", "ALN", "CONDITION", None, None),
    "INSPECTION_ZONE": ("Inspection zone", "ALN", "ZONE", None, None),
    "BENCH_COUNT": ("Number of benches", "NUMERIC", None, 0, 12),
    "MANUFACTURER": ("Manufacturer", "ALN", "MANUFACTURER", None, None),
    "MATERIAL": ("Main material", "ALN", "MATERIAL", None, None),
    "HEIGHT_M": ("Height in metres", "NUMERIC", None, 0.5, 4.0),
    "COLOUR": ("Colour", "ALN", "COLOUR", None, None),
    "CERTIFIED_CSA": ("CSA certified", "ALN", "YESNO", None, None),
    "APPARATUS_TYPE": ("Apparatus type", "ALN", "APPARATUS_TYPE", None, None),
    "COMPONENT_TYPE": ("Component type", "ALN", "COMPONENT_TYPE", None, None),
}
LOCATION_ATTRS = ["WARD", "AREA_M2", "ACCESSIBLE", "SHADE", "FENCED", "AGE_GROUP",
                  "INSTALL_YEAR", "CONDITION", "LIGHTING", "WASHROOM_NEARBY",
                  "WATER_PLAY", "INSPECTION_ZONE", "BENCH_COUNT"]
CLASSES = {  # class_id -> (description, parent_class_id, object_type, attrs in order)
    # A nested tree that follows the location and asset hierarchy, PARK at the top
    "PARK": ("Park", None, "LOCATION", ["WARD", "AREA_M2", "INSPECTION_ZONE",
                                                   "WASHROOM_NEARBY", "LIGHTING"]),
    "PLAYGROUND": ("Playground", "PARK", "LOCATION", LOCATION_ATTRS),
    "PLAYSPACE": ("Playspace", "PLAYGROUND", "LOCATION",
                  ["SURFACE_TYPE"] + [a for a in LOCATION_ATTRS if a != "WATER_PLAY"]),
    "APPARATUS": ("Play apparatus", "PLAYSPACE", "ASSET",
                  ["APPARATUS_TYPE", "MANUFACTURER", "MATERIAL", "INSTALL_YEAR", "CONDITION",
                   "HEIGHT_M", "AGE_GROUP", "COLOUR", "CERTIFIED_CSA"]),
    "COMPONENT": ("Play component", "APPARATUS", "ASSET",
                  ["COMPONENT_TYPE", "MANUFACTURER", "MATERIAL", "INSTALL_YEAR", "CONDITION",
                   "HEIGHT_M", "COLOUR", "CERTIFIED_CSA", "ACCESSIBLE"]),
}
SPECS_PER_OWNER = {"LOCATION": (8, 13), "ASSET": (7, 9)}
# R-SPC-01: a real attribute that is not defined for the owner's class
FOREIGN_ATTR = {"LOCATION": "MANUFACTURER", "ASSET": "WARD"}
# R-SPC-02: plausible but invalid values (none is in any domain or value map)
BAD_DOMAIN_VALUES = ["Unknown", "TBD", "N/A", "Other", "See notes", "Y"]
# Cosmetic noise the Stage step must fix: old surface names (value map) and spaces (trim)
OLD_SURFACE_VALUES = ["Cedar Weave ", "Cedar Weave Mulch", "Wood Fibre", "Rainbow Turf"]
PLAYSPACE_AREAS = ["Junior Play Area", "Senior Play Area", "Tot Lot", "Accessible Play Area",
                   "Swing Area", "Nature Play Area"]
PARK_SUFFIXES = ["Park", "Park", "Park", "Parkette", "Commons", "Green", "Square"]

LOC_COLS = ["location_id", "description", "status", "parent_location_id", "address_code"]
AST_COLS = ["asset_num", "description", "status", "location_id", "parent_asset_num",
            "address_code", "install_date"]

SEED = 42


# ---- helpers --------------------------------------------------------------
def U(salt, *cols):
    """A uniform number in [0, 1) from a hash of the seed, a salt and the columns."""
    h = F.xxhash64(F.lit(SEED), F.lit(salt), *[F.col(c) if isinstance(c, str) else c for c in cols])
    return F.pmod(h, F.lit(1_000_000_007)).cast("double") / F.lit(1_000_000_007.0)


def pick(values, u):
    arr = F.array(*[F.lit(v) for v in values])
    return F.element_at(arr, (F.floor(u * len(values)) + 1).cast("int"))


def status_from(u):
    expr = None
    for cut, value in STATUS_CUTS:
        expr = F.when(u < cut, value) if expr is None else expr.when(u < cut, value)
    return expr


def count(n_base, scale):
    return max(1, int(round(n_base * scale)))


def loc_bk(col):
    return F.concat(F.lit("location_id="), col, F.lit(f", site_id={SITE_ID}"))


def ast_bk(col):
    return F.concat(F.lit("asset_num="), col, F.lit(f", site_id={SITE_ID}"))


def faker_pools(seed):
    fake = Faker("en_CA")
    Faker.seed(seed)
    surnames = sorted({fake.last_name() for _ in range(2000)})[:400]
    streets = sorted({fake.street_name() for _ in range(2000)})[:300]
    cities = sorted({fake.city() for _ in range(500)})[:20]
    postcodes = [fake.postcode() for _ in range(1000)]
    makers = []
    while len(makers) < 8:
        name = fake.last_name() + " Play Systems"
        if name not in makers:
            makers.append(name)
    return dict(surnames=surnames, streets=streets, cities=cities,
                postcodes=postcodes, makers=makers)


# ---- writing --------------------------------------------------------------
class Writer:
    def __init__(self, spark, out, single_file):
        self.spark, self.out, self.single = spark, out.rstrip("/"), single_file
        jvm = spark._jvm
        self.Path = jvm.org.apache.hadoop.fs.Path
        self.conf = spark._jsc.hadoopConfiguration()

    def _fs(self, path):
        return self.Path(path).getFileSystem(self.conf)

    def csv(self, df, rel, order, cols=None):
        """Write df as rel (e.g. landing/x/ext_001/foo.csv), sorted by order,
        keeping cols. One file at small scales, a folder of part files otherwise."""
        cols = cols or df.columns
        path = f"{self.out}/{rel}"
        opts = dict(header=True, quote='"', escape='"', nullValue="", emptyValue="",
                    ignoreLeadingWhiteSpace=False, ignoreTrailingWhiteSpace=False,
                    lineSep="\n", encoding="UTF-8")
        if not self.single:
            df.select(*cols).write.mode("overwrite").options(**opts).csv(path[:-4])
            return
        tmp = path + ".tmp"
        (df.repartition(1).sortWithinPartitions(*order).select(*cols)
           .write.mode("overwrite").options(**opts).csv(tmp))
        fs = self._fs(tmp)
        parts = [s.getPath() for s in fs.listStatus(self.Path(tmp))
                 if s.getPath().getName().startswith("part-")]
        dst = self.Path(path)
        fs.delete(dst, False)
        if parts:
            fs.rename(parts[0], dst)
        fs.delete(self.Path(tmp), True)
        # Spark writes no header for an empty frame: add one
        if not fs.exists(dst) or fs.getFileStatus(dst).getLen() == 0:
            self.text(rel, ",".join(cols) + "\n")

    def text(self, rel, content):
        path = self.Path(f"{self.out}/{rel}")
        stream = self._fs(f"{self.out}/{rel}").create(path, True)
        stream.write(bytearray(content.encode("utf-8")))
        stream.close()


# ---- build ----------------------------------------------------------------
def build(spark, scale, pools):
    n_parks = count(BASE["parks"], scale)
    n_pg = count(BASE["playgrounds"], scale)
    n_addr = count(BASE["addresses"], scale)

    # Addresses: 5% INACTIVE. Clean rows only use ACTIVE codes.
    addr = (spark.range(n_addr).select((F.col("id") + 1).alias("n"))
            .withColumn("address_code", F.format_string("AD-%06d", "n"))
            .withColumn("street_number", (F.floor(U("addr_no", "n") * 2400) + 1).cast("string"))
            .withColumn("street_name", pick(pools["streets"], U("addr_street", "n")))
            .withColumn("city", pick(pools["cities"], U("addr_city", "n")))
            .withColumn("postal_code", pick(pools["postcodes"], U("addr_post", "n")))
            .withColumn("status", F.when(U("addr_status", "n") < INACTIVE_ADDRESS_SHARE, "INACTIVE")
                        .otherwise("ACTIVE"))
            .withColumn("idx", F.row_number().over(Window.partitionBy("status").orderBy("n")) - 1)
            .localCheckpoint())
    n_by_status = {r["status"]: r["count"] for r in addr.groupBy("status").count().collect()}
    n_active, n_inactive = n_by_status.get("ACTIVE", 0), n_by_status.get("INACTIVE", 0)
    if n_inactive == 0:
        raise SystemExit("scale too small: no INACTIVE address to plant defects with")
    active = addr.filter("status = 'ACTIVE'").select(F.col("idx").alias("_ai"),
                                                       F.col("address_code").alias("_active_code"))
    inactive = addr.filter("status = 'INACTIVE'").select(F.col("idx").alias("_ii"),
                                                           F.col("address_code").alias("_inactive_code"))

    def with_active_address(df, salt, key):
        df = df.withColumn("_ai", F.floor(U(salt, key) * n_active).cast("long"))
        return df.join(F.broadcast(active) if n_active < 200000 else active, "_ai", "left").drop("_ai")

    # Parks (pre-load, not in the extract)
    parks = (spark.range(n_parks).select((F.col("id") + 1).alias("seq"))
             .withColumn("location_id", F.format_string("PK-%06d", "seq"))
             .withColumn("description", F.concat_ws(" ", pick(pools["surnames"], U("pk_name", "seq")),
                                                    pick(PARK_SUFFIXES, U("pk_suffix", "seq"))))
             .withColumn("status", F.lit("OPERATING"))
             .withColumn("parent_location_id", F.lit("ROOT")))
    parks = with_active_address(parks, "pk_addr", "seq").withColumnRenamed("_active_code", "address_code").localCheckpoint()

    # Playgrounds
    pg = (spark.range(n_pg).select((F.col("id") + 1).alias("seq"))
          .withColumn("location_id", F.format_string("PG-%07d", "seq"))
          .withColumn("_park_seq", (F.floor(U("pg_park", "seq") * n_parks) + 1).cast("long")))
    pg = (pg.join(parks.select(F.col("seq").alias("_park_seq"), F.col("location_id").alias("parent_location_id"),
                               F.col("description").alias("_park_name"), F.col("address_code").alias("_park_addr")),
                  "_park_seq")
          .withColumn("description", F.concat(F.col("_park_name"), F.lit(" Playground")))
          .withColumn("status", status_from(U("pg_status", "seq"))))
    pg = with_active_address(pg, "pg_addr", "seq")
    pg = (pg.withColumn("address_code", F.when(U("pg_own_addr", "seq") < 0.7, F.col("_park_addr"))
                        .otherwise(F.col("_active_code")))
          .withColumn("class_id", F.lit("PLAYGROUND"))
          .select("seq", *LOC_COLS, "class_id")).localCheckpoint()

    # Playspaces: 1.4 per playground
    ps = (pg.select(F.col("seq").alias("_pseq"), F.col("location_id").alias("parent_location_id"),
                    F.col("description").alias("_pdesc"), F.col("address_code"))
          .withColumn("_n", 1 + (U("ps_n", "_pseq") < 0.4).cast("int"))
          .withColumn("_i", F.explode(F.sequence(F.lit(1), F.col("_n"))))
          .withColumn("seq", F.row_number().over(Window.orderBy("_pseq", "_i")).cast("long"))
          .withColumn("location_id", F.format_string("PS-%07d", "seq"))
          .withColumn("description", F.concat(F.col("_pdesc"), F.lit(" - "),
                                              pick(PLAYSPACE_AREAS, U("ps_area", "seq"))))
          .withColumn("status", status_from(U("ps_status", "seq")))
          .withColumn("class_id", F.lit("PLAYSPACE"))
          .select("seq", *LOC_COLS, "class_id")).localCheckpoint()

    # Apparatus: 3.7 per playspace (2 to 6)
    app = (ps.select(F.col("seq").alias("_pseq"), F.col("location_id"), F.col("address_code"),
                     F.col("description").alias("_pdesc"))
           .withColumn("_n", 2 + F.floor(U("app_n", "_pseq") * 4).cast("int")
                       + (U("app_n2", "_pseq") < 0.2).cast("int"))
           .withColumn("_i", F.explode(F.sequence(F.lit(1), F.col("_n"))))
           .withColumn("seq", F.row_number().over(Window.orderBy("_pseq", "_i")).cast("long"))
           .withColumn("asset_num", F.format_string("A-%07d", "seq"))
           .withColumn("_type", pick(DOMAINS["APPARATUS_TYPE"], U("app_type", "seq")))
           .withColumn("description", F.concat(F.initcap("_type"), F.lit(" - "),
                                               F.regexp_replace("_pdesc", " Playground - ", " - ")))
           .withColumn("status", status_from(U("app_status", "seq")))
           .withColumn("parent_asset_num", F.lit(None).cast("string"))
           .withColumn("install_date", F.date_format(
               F.date_add(F.lit("1995-01-01").cast("date"), F.floor(U("app_date", "seq") * 10950).cast("int")),
               "yyyy-MM-dd"))
           .withColumn("class_id", F.lit("APPARATUS"))
           .select("seq", *AST_COLS, "class_id")).localCheckpoint()
    n_app = app.count()

    # Components: 1.65 per apparatus (1 to 3)
    comp = (app.select(F.col("seq").alias("_pseq"), F.col("asset_num").alias("parent_asset_num"),
                       "location_id", "address_code", "install_date")
            .withColumn("_n", 1 + F.floor(U("comp_n", "_pseq") * 2).cast("int")
                        + (U("comp_n2", "_pseq") < 0.15).cast("int"))
            .withColumn("_i", F.explode(F.sequence(F.lit(1), F.col("_n"))))
            .withColumn("seq", (F.row_number().over(Window.orderBy("_pseq", "_i")) + n_app).cast("long"))
            .withColumn("asset_num", F.format_string("A-%07d", "seq"))
            .withColumn("description", F.concat(
                F.initcap(pick(DOMAINS["COMPONENT_TYPE"], U("comp_type", "seq"))),
                F.lit(" for "), F.col("parent_asset_num")))
            .withColumn("status", status_from(U("comp_status", "seq")))
            .withColumn("class_id", F.lit("COMPONENT"))
            .select("seq", *AST_COLS, "class_id")).localCheckpoint()

    return dict(addr=addr, parks=parks, inactive=inactive, n_inactive=n_inactive,
                levels=[("location_playground", "location", pg, None, "parent_location_id", "PK-9%05d"),
                        ("location_playspace", "location", ps, "location_playground", "parent_location_id", "PG-9%06d"),
                        ("asset_play_apparatus", "asset", app, "location_playspace", "location_id", None),
                        ("asset_play_component", "asset", comp, "asset_play_apparatus", "parent_asset_num", None)])


def plant_record_defects(obj, kind, df, parent_fates, parent_col, missing_fmt, inactive, n_inactive):
    """Adds fate columns to the clean rows and returns (clean, source rows)."""
    key = "location_id" if kind == "location" else "asset_num"
    bk = loc_bk if kind == "location" else ast_bk
    df = df.withColumn("bk", bk(F.col(key)))
    if parent_fates is not None:
        df = df.join(parent_fates.select(F.col("_key").alias(parent_col), F.col("fate").alias("_p_fate"),
                                         F.col("bk").alias("_p_bk"), F.col("root_bk").alias("_p_root")),
                     parent_col, "left")
    else:
        df = (df.withColumn("_p_fate", F.lit("CLEAN")).withColumn("_p_bk", F.lit(None).cast("string"))
                .withColumn("_p_root", F.lit(None).cast("string")))
    eligible = F.col("_p_fate") == "CLEAN"
    # Each defect type takes the k eligible rows with the lowest hash for that
    # type: exact counts, never two defects on one row, and at least
    # MIN_PER_TYPE of each so small scales still show every rule.
    n = df.count()
    df = df.withColumn("defect", F.lit(None).cast("string"))
    for name, rate in RECORD_DEFECTS[obj]:
        k = max(MIN_PER_TYPE, int(round(rate * n)))
        free = eligible & F.col("defect").isNull()
        rank = F.row_number().over(Window.partitionBy(free).orderBy(U(name + ":" + obj, key)))
        df = df.withColumn("defect", F.when(free & (rank <= k), F.lit(name)).otherwise(F.col("defect")))
        df = df.localCheckpoint()
    df = (df.withColumn("fate", F.when(~eligible, "BLOCKED").when(F.col("defect").isNotNull(), "REJECTED")
                        .otherwise("CLEAN"))
            .withColumn("blocked_by_bk", F.when(F.col("fate") == "BLOCKED", F.col("_p_bk")))
            .withColumn("root_bk", F.when(F.col("fate") == "REJECTED", F.col("bk"))
                        .when(F.col("fate") == "BLOCKED", F.coalesce("_p_root", "_p_bk"))))

    # which column a required_empty defect blanks
    req_cols = ["status", "description"] + (["location_id"] if kind == "asset" else [])
    df = df.withColumn("_req_col", pick(req_cols, U("reqcol:" + obj, key)))
    # inactive address for address defects
    df = df.withColumn("_ii", F.floor(U("inact:" + obj, key) * n_inactive).cast("long"))
    df = df.join(F.broadcast(inactive), "_ii", "left").drop("_ii")

    cols = LOC_COLS if kind == "location" else AST_COLS
    d = F.col("defect")
    bad = {c: F.col(c) for c in cols}
    if missing_fmt:
        bad["parent_location_id"] = F.when(d == "parent_missing", F.format_string(missing_fmt, "seq")) \
            .otherwise(bad["parent_location_id"])
    if kind == "asset":
        bad["location_id"] = F.when(d == "location_missing", F.format_string("PS-9%06d", "seq")) \
            .otherwise(bad["location_id"])
        bad["parent_asset_num"] = F.when(d == "parent_asset_missing", F.format_string("A-9%06d", "seq")) \
            .otherwise(bad["parent_asset_num"])
    bad["address_code"] = F.when(d == "inactive_address", F.col("_inactive_code")).otherwise(F.col("address_code"))
    for c in req_cols:
        bad[c] = F.when((d == "required_empty") & (F.col("_req_col") == c), F.lit(None)).otherwise(bad[c])
    filler = " - legacy record migrated from the asset registry, see old inspection notes for history"
    bad["description"] = F.when(d == "too_long", F.concat(F.col("description"), F.lit(filler))) \
        .otherwise(bad["description"])

    col_of = (F.when(d.isin("parent_missing"), "parent_location_id")
              .when(d == "location_missing", "location_id").when(d == "parent_asset_missing", "parent_asset_num")
              .when(d == "inactive_address", "address_code").when(d == "required_empty", F.col("_req_col"))
              .when(d == "duplicate_key", key).when(d == "too_long", "description"))
    df = df.withColumn("defect_col", col_of)
    for c in cols:
        df = df.withColumn("src_" + c, bad[c])
    df = df.withColumn("bad_value", F.when(d == "duplicate_key", F.col(key))
                       .otherwise(F.coalesce(*[F.when(F.col("defect_col") == c, F.coalesce(F.col("src_" + c), F.lit("")))
                                               for c in cols])))
    df = df.withColumn("_key", F.col(key)).localCheckpoint()

    main = df.select("seq", *[F.col("src_" + c).alias(c) for c in cols], F.lit(0).alias("_dup"))
    dup = (df.filter(d == "duplicate_key")
             .select("seq", *[(F.concat(F.col(c), F.lit(" (second copy)")) if c == "description" else F.col(c)).alias(c)
                              for c in cols], F.lit(1).alias("_dup")))
    src = main.unionByName(dup)
    src = src.withColumn("source_row", F.row_number().over(Window.orderBy(key, "_dup"))).localCheckpoint()
    return df, src


def build_specs(owner_kind, owners, attr_meta, makers):
    """owners: clean record frame with _key, class_id, fate, bk, root_bk."""
    id_col = "location_id" if owner_kind == "LOCATION" else "asset_num"
    lo, hi = SPECS_PER_OWNER[owner_kind]
    by_class = None
    for cls, (_, _, otype, attrs) in CLASSES.items():
        if otype != owner_kind or cls == "PARK":
            continue
        arr = F.array(*[F.lit(a) for a in attrs])
        by_class = F.when(F.col("class_id") == cls, arr) if by_class is None else by_class.when(F.col("class_id") == cls, arr)
    s = (owners.select(F.col("_key").alias(id_col), "class_id", F.col("fate").alias("owner_fate"),
                       F.col("bk").alias("owner_bk"), F.coalesce("root_bk", "bk").alias("owner_root"))
         .withColumn("_k", lo + F.floor(U("spec_k", id_col) * (hi - lo + 1)).cast("int"))
         .select("*", F.posexplode(by_class).alias("pos", "attr_id"))
         .filter(F.col("pos") < F.col("_k"))
         .join(F.broadcast(attr_meta), "attr_id"))
    u = U("spec_val", id_col, "attr_id")
    s = s.withColumn("value", F.when(F.col("kind") == "DOMAIN",
                                     F.element_at("dom", (F.floor(u * F.size("dom")) + 1).cast("int")))
                     .when(F.col("kind") == "INT", (F.col("lo") + F.floor(u * (F.col("hi") - F.col("lo") + 1))).cast("long").cast("string"))
                     .otherwise(F.format_string("%.1f", F.col("lo") + u * (F.col("hi") - F.col("lo")))))
    # defects only on specs of owners that load; specs of other owners are BLOCKED (R-SPC-03)
    clean_owner = F.col("owner_fate") == "CLEAN"
    ud = U("spec_defect", id_col, "attr_id")
    avg = (lo + hi) / 2.0
    foreign = F.lit(FOREIGN_ATTR[owner_kind])
    has_dom = F.col("kind") == "DOMAIN"
    s = s.withColumn("defect", F.when(~clean_owner, F.lit(None))
                     .when((F.col("pos") == 0) & (U("spec_foreign", id_col) < SPEC_ATTR_NOT_IN_CLASS * avg), "attr_not_in_class")
                     .when(has_dom & (ud < SPEC_OUT_OF_DOMAIN), "out_of_domain")
                     .when((ud >= SPEC_OUT_OF_DOMAIN) & (ud < SPEC_OUT_OF_DOMAIN + SPEC_COSMETIC), "cosmetic"))
    foreign_value = (pick(makers, U("spec_fval", id_col)) if owner_kind == "LOCATION"
                     else (F.floor(U("spec_fval", id_col) * 25) + 1).cast("string"))
    old_surface = pick(OLD_SURFACE_VALUES, U("spec_old", id_col))
    d = F.col("defect")
    s = (s.withColumn("src_attr_id", F.when(d == "attr_not_in_class", foreign).otherwise(F.col("attr_id")))
          .withColumn("src_value", F.when(d == "attr_not_in_class", foreign_value)
                      .when(d == "out_of_domain", pick(BAD_DOMAIN_VALUES, U("spec_bad", id_col, "attr_id")))
                      .when((d == "cosmetic") & (F.col("attr_id") == "SURFACE_TYPE"), old_surface)
                      .when(d == "cosmetic", F.concat(F.col("value"), F.lit("  ")))
                      .otherwise(F.col("value")))
          .withColumn("expected_value", F.when(d == "cosmetic", F.when(
              F.col("attr_id") == "SURFACE_TYPE",
              F.when(F.col("src_value").isin("Rainbow Turf"), "Rubber - Rainbow Turf").otherwise("Engineered Wood Fibre"))
              .otherwise(F.col("value"))))
          .withColumn("fate", F.when(~clean_owner, "BLOCKED")
                      .when(d.isin("attr_not_in_class", "out_of_domain"), "REJECTED").otherwise("CLEAN"))
          .withColumn("bk", F.concat(F.lit(id_col + "="), F.col(id_col), F.lit(", attr_id="), F.col("src_attr_id")))
          .withColumn("source_row", F.row_number().over(Window.orderBy(id_col, "pos")))
          .drop("dom", "lo", "hi", "_k")
          .localCheckpoint())
    return s


# ---- answers ----------------------------------------------------------------
def record_answers(obj, kind, clean, src):
    key = "location_id" if kind == "location" else "asset_num"
    rows = src.groupBy("seq").agg(F.array_join(
        F.sort_array(F.collect_list("source_row")).cast("array<string>"), ";").alias("source_row"))
    rule_expr = None
    for name, (rl, ra, cat) in RULES.items():
        r = rl if kind == "location" else ra
        if r is None:
            continue
        rule_expr = F.when(F.col("defect") == name, r) if rule_expr is None else rule_expr.when(F.col("defect") == name, r)
    cat_expr = F.when(F.col("defect") == "inactive_address", "LOAD").otherwise("DATA")
    base = clean.join(rows, "seq")
    defects = (base.filter(F.col("fate") == "REJECTED")
               .select(F.lit(obj).alias("object"), F.col("bk").alias("business_key"), "source_row",
                       F.col("defect").alias("defect_type"), rule_expr.alias("rule_id"),
                       cat_expr.alias("category"), F.col("defect_col").alias("column"), "bad_value",
                       F.lit("REJECTED").alias("expected_result"), F.col(key).alias("_key")))
    blocked = (base.filter(F.col("fate") == "BLOCKED")
               .select(F.lit(obj).alias("object"), F.col("bk").alias("business_key"), "source_row",
                       F.lit("R-DEP-01").alias("rule_id"), F.col("blocked_by_bk").alias("blocked_by_key"),
                       F.col("root_bk").alias("root_cause_key")))
    return defects, blocked


def spec_answers(obj, s):
    defects = (s.filter(F.col("defect").isNotNull())
               .select(F.lit(obj).alias("object"), F.col("bk").alias("business_key"),
                       F.col("source_row").cast("string").alias("source_row"),
                       F.col("defect").alias("defect_type"),
                       F.when(F.col("defect") == "attr_not_in_class", "R-SPC-01")
                       .when(F.col("defect") == "out_of_domain", "R-SPC-02").alias("rule_id"),
                       F.when(F.col("defect") == "cosmetic", "NONE").otherwise("DATA").alias("category"),
                       F.when(F.col("defect") == "attr_not_in_class", "attr_id").otherwise("value").alias("column"),
                       F.when(F.col("defect") == "attr_not_in_class", F.col("src_attr_id"))
                       .otherwise(F.col("src_value")).alias("bad_value"),
                       F.when(F.col("defect") == "cosmetic",
                              F.concat(F.lit("LOADED as '"), F.col("expected_value"), F.lit("'")))
                       .otherwise("REJECTED").alias("expected_result"),
                       F.lit(None).cast("string").alias("_key")))
    blocked = (s.filter(F.col("fate") == "BLOCKED")
               .select(F.lit(obj).alias("object"), F.col("bk").alias("business_key"),
                       F.col("source_row").cast("string").alias("source_row"),
                       F.lit("R-SPC-03").alias("rule_id"), F.col("owner_bk").alias("blocked_by_key"),
                       F.col("owner_root").alias("root_cause_key")))
    return defects, blocked


# ---- main -------------------------------------------------------------------
def main(argv=None):
    global SEED
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--dataset", default=DATASET, choices=[DATASET])
    p.add_argument("--scale", type=float, default=1.0, help="1, 50 or 300 (fractions work for quick tests)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default="data/", help="local folder or s3://bucket/prefix")
    p.add_argument("--files", choices=["auto", "single", "parts"], default="auto",
                   help="single: one CSV per object; parts: a folder of part files (auto: single up to scale 1)")
    a = p.parse_args(argv)
    SEED = a.seed
    single = a.files == "single" or (a.files == "auto" and a.scale <= 1)

    spark = (SparkSession.builder.appName("generate-data")
             .config("spark.sql.shuffle.partitions", "8" if a.scale <= 1 else "200")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.memory", "4g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    w = Writer(spark, a.out, single)
    pools = faker_pools(a.seed)
    DOMAINS["MANUFACTURER"] = pools["makers"]
    root = f"landing/{DATASET}"
    ans = f"answers/{DATASET}"

    built = build(spark, a.scale, pools)

    # pre-load files
    w.csv(built["parks"].select(*LOC_COLS), f"preload/{DATASET}/parks.csv", ["location_id"])
    w.csv(built["addr"].select("address_code", "street_number", "street_name", "city", "postal_code", "status"),
          f"preload/{DATASET}/addresses.csv", ["address_code"])

    # reference data (ext_001 only)
    dv = [(d, v, v.title()) for d, vals in DOMAINS.items() for v in vals]
    ref = {
        "domain_value": spark.createDataFrame(dv, "domain_id string, value string, description string"),
        "attribute": spark.createDataFrame([(k, v[0], v[1], v[2]) for k, v in ATTRIBUTES.items()],
                                           "attr_id string, description string, data_type string, domain_id string"),
        "class": spark.createDataFrame([(k, v[0], v[1]) for k, v in CLASSES.items()],
                                       "class_id string, description string, parent_class_id string"),
        "class_spec": spark.createDataFrame([(k, attr, v[2]) for k, v in CLASSES.items() for attr in v[3]],
                                            "class_id string, attr_id string, object_type string"),
    }
    ref_order = {"domain_value": ["domain_id", "value"], "attribute": ["attr_id"], "class": ["class_id"],
                 "class_spec": ["class_id", "attr_id"]}
    attr_meta = spark.createDataFrame(
        [(k, "DOMAIN" if v[2] else ("INT" if isinstance(v[3], int) else "DEC"),
          DOMAINS[v[2]] if v[2] else [], float(v[3] or 0), float(v[4] or 0)) for k, v in ATTRIBUTES.items()],
        "attr_id string, kind string, dom array<string>, lo double, hi double")

    # records, top down, so a failed parent blocks its children
    fates, clean, src = {}, {}, {}
    for obj, kind, df, parent, parent_col, missing_fmt in built["levels"]:
        c, s = plant_record_defects(obj, kind, df, fates.get(parent), parent_col, missing_fmt,
                                    built["inactive"], built["n_inactive"])
        clean[obj], src[obj], fates[obj] = c, s, c.select("_key", "fate", "bk", "root_bk")

    loc_owners = clean["location_playground"].unionByName(clean["location_playspace"], allowMissingColumns=True)
    ast_owners = clean["asset_play_apparatus"].unionByName(clean["asset_play_component"], allowMissingColumns=True)
    specs = {"location_spec": build_specs("LOCATION", loc_owners, attr_meta, pools["makers"]),
             "asset_spec": build_specs("ASSET", ast_owners, attr_meta, pools["makers"])}

    # answer frames for ext_001
    d_parts, b_parts = [], []
    for obj, kind, *_ in built["levels"]:
        dd, bb = record_answers(obj, kind, clean[obj], src[obj])
        d_parts.append(dd)
        b_parts.append(bb)
    for obj, s in specs.items():
        dd, bb = spec_answers(obj, s)
        d_parts.append(dd)
        b_parts.append(bb)
    defects = d_parts[0]
    for x in d_parts[1:]:
        defects = defects.unionByName(x)
    blocked = b_parts[0]
    for x in b_parts[1:]:
        blocked = blocked.unionByName(x)

    # which DATA defects ext_002 fixes (R-SPC-01 needs a class spec change, so it stays open)
    fixable = (F.col("category") == "DATA") & (F.col("defect_type") != "attr_not_in_class")
    defects = (defects.withColumn("fixed_in_ext_002", fixable & (U("fix", "business_key", "defect_type") < FIX_SHARE))
               .withColumn("defect_id", F.format_string("D-%05d", F.row_number().over(
                   Window.orderBy(F.when(F.col("category") == "NONE", 1).otherwise(0), "object", "business_key"))))
               .localCheckpoint())
    fixed_roots = defects.filter("fixed_in_ext_002 AND category <> 'NONE'").select(
        F.col("business_key").alias("_root"), F.col("defect_id").alias("_root_defect"))
    blocked = (blocked.join(fixed_roots.withColumnRenamed("_root", "root_cause_key"), "root_cause_key", "left")
               .join(defects.select(F.col("business_key").alias("root_cause_key"),
                                    F.col("defect_id").alias("root_cause_defect_id")), "root_cause_key", "left")
               .withColumn("unblocked_in_ext_002", F.col("_root_defect").isNotNull())
               .drop("_root_defect").localCheckpoint())

    # ---- ext_001 ------------------------------------------------------------
    ext1 = f"{root}/ext_001"
    counts1 = {}
    for name, df in ref.items():
        w.csv(df, f"{ext1}/{name}.csv", ref_order[name])
        counts1[name] = df.count()
    for obj, kind, *_ in built["levels"]:
        cols = LOC_COLS if kind == "location" else AST_COLS
        key = cols[0]
        w.csv(src[obj], f"{ext1}/{obj}.csv", [key, "_dup"], cols)
        counts1[obj] = src[obj].count()
    for obj, s in specs.items():
        id_col = "location_id" if obj == "location_spec" else "asset_num"
        w.csv(s.select(id_col, F.col("src_attr_id").alias("attr_id"), F.col("src_value").alias("value"), "pos"),
              f"{ext1}/{obj}.csv", [id_col, "pos"], [id_col, "attr_id", "value"])
        counts1[obj] = s.count()
    w.text(f"{ext1}/extract.json", json.dumps(dict(
        dataset=DATASET, extract_id="ext_001", extract_date=EXTRACT_DATES["ext_001"], snapshot="full",
        scale=a.scale, seed=a.seed, row_counts=counts1), indent=2) + "\n")

    defect_cols = ["defect_id", "object", "business_key", "source_row", "defect_type", "rule_id", "category",
                   "column", "bad_value", "expected_result", "fixed_in_ext_002"]
    w.csv(defects.select(*defect_cols), f"{ans}/ext_001/defects.csv", ["defect_id"])
    w.csv(blocked.select("object", "business_key", "source_row", "rule_id", "blocked_by_key", "root_cause_key",
                         "root_cause_defect_id", "unblocked_in_ext_002"),
          f"{ans}/ext_001/blocked.csv", ["object", "business_key"])

    # ---- ext_002: corrected rows only ---------------------------------------
    ext2 = f"{root}/ext_002"
    counts2, expected2 = {}, []
    fixed_keys = defects.filter("fixed_in_ext_002").select(
        F.col("business_key").alias("bk"), F.col("defect_id").alias("_fix_id"), F.col("rule_id").alias("_fix_rule"))
    unblock = blocked.filter("unblocked_in_ext_002").select(
        F.col("business_key").alias("bk"), F.col("root_cause_defect_id").alias("_ub_id"))
    for name, df in ref.items():
        w.csv(df.limit(0), f"{ext2}/{name}.csv", ref_order[name])
        counts2[name] = 0
    resend_owner_bks = []
    for obj, kind, *_ in built["levels"]:
        cols = LOC_COLS if kind == "location" else AST_COLS
        key = cols[0]
        c = clean[obj].join(fixed_keys, "bk", "left").join(unblock, "bk", "left")
        c = c.withColumn("_corr", (F.col("fate") == "CLEAN") & (U("corr:" + obj, key) < CORRECTION_SHARE))
        rows = c.filter(F.col("_fix_id").isNotNull() | F.col("_ub_id").isNotNull() | F.col("_corr"))
        rows = (rows.withColumn("description", F.when(F.col("_corr"), F.concat(F.col("description"), F.lit(" (renewed)")))
                                .otherwise(F.col("description")))
                .withColumn("reason", F.when(F.col("_fix_id").isNotNull(), "FIX")
                            .when(F.col("_ub_id").isNotNull(), "UNBLOCKED").otherwise("CORRECTION"))
                .withColumn("expected_action", F.when(F.col("_corr"), "UPDATE").otherwise("INSERT"))
                .withColumn("source_row", F.row_number().over(Window.orderBy(key)).cast("string"))
                .localCheckpoint())
        w.csv(rows, f"{ext2}/{obj}.csv", [key], cols)
        counts2[obj] = rows.count()
        expected2.append(rows.select(F.lit(obj).alias("object"), F.col("bk").alias("business_key"), "source_row",
                                     "reason", "expected_action",
                                     F.coalesce("_fix_id", "_ub_id").alias("defect_id"),
                                     F.when(F.col("_fix_id").isNotNull(), F.col("_fix_rule"))
                                     .when(F.col("_ub_id").isNotNull(), "R-DEP-01").alias("resolves_rule")))
        resend_owner_bks.append(rows.filter("reason <> 'CORRECTION'").select(F.col("bk").alias("owner_bk")))
    owners_back = resend_owner_bks[0]
    for x in resend_owner_bks[1:]:
        owners_back = owners_back.unionByName(x)

    for obj, s in specs.items():
        id_col = "location_id" if obj == "location_spec" else "asset_num"
        sfix = defects.filter("fixed_in_ext_002").select(F.col("business_key").alias("bk"),
                                                          F.col("defect_id").alias("_fix_id"))
        s2 = (s.join(sfix, "bk", "left").join(unblock, "bk", "left")
              .join(defects.select(F.col("business_key").alias("bk"), F.col("defect_id").alias("_any_id")), "bk", "left"))
        fix_owners = s2.filter(F.col("_fix_id").isNotNull()).select("owner_bk").distinct()
        # owner came back (fixed or unblocked): all its specs, all INSERT
        back = s2.join(owners_back, "owner_bk", "left_semi")
        back = (back.withColumn("out_attr", F.col("attr_id")).withColumn("out_value", F.col("value"))
                .withColumn("reason", F.lit("UNBLOCKED")).withColumn("expected_action", F.lit("INSERT"))
                .withColumn("defect_id", F.col("_ub_id")).withColumn("resolves_rule", F.lit("R-SPC-03")))
        # owner loaded but some spec was rejected and is now fixed: resend the whole set
        sset = s2.join(fix_owners, "owner_bk", "left_semi")
        sset = (sset.withColumn("out_attr", F.when(F.col("_fix_id").isNotNull(), F.col("attr_id")).otherwise(F.col("src_attr_id")))
                .withColumn("out_value", F.when(F.col("_fix_id").isNotNull(), F.col("value")).otherwise(F.col("src_value")))
                .withColumn("reason", F.when(F.col("_fix_id").isNotNull(), "FIX")
                            .when(F.col("fate") == "REJECTED", "NOT_FIXED").otherwise("SPEC_SET_RESEND"))
                .withColumn("expected_action", F.when(F.col("_fix_id").isNotNull(), "INSERT")
                            .when(F.col("fate") == "REJECTED", "REJECTED_AGAIN").otherwise("SKIP"))
                .withColumn("defect_id", F.when(F.col("fate") == "REJECTED", F.col("_any_id")))
                .withColumn("resolves_rule", F.when(F.col("_fix_id").isNotNull(), "R-SPC-02")))
        both = back.unionByName(sset)
        both = (both.withColumn("source_row", F.row_number().over(Window.orderBy(id_col, "pos")).cast("string"))
                .withColumn("out_bk", F.concat(F.lit(id_col + "="), F.col(id_col), F.lit(", attr_id="), F.col("out_attr")))
                .localCheckpoint())
        w.csv(both.select(id_col, "pos", F.col("out_attr").alias("attr_id"), F.col("out_value").alias("value")),
              f"{ext2}/{obj}.csv", [id_col, "pos"], [id_col, "attr_id", "value"])
        counts2[obj] = both.count()
        expected2.append(both.select(F.lit(obj).alias("object"), F.col("out_bk").alias("business_key"),
                                     "source_row", "reason", "expected_action", "defect_id", "resolves_rule"))
    w.text(f"{ext2}/extract.json", json.dumps(dict(
        dataset=DATASET, extract_id="ext_002", extract_date=EXTRACT_DATES["ext_002"], snapshot="corrections",
        scale=a.scale, seed=a.seed, row_counts=counts2), indent=2) + "\n")
    exp2 = expected2[0]
    for x in expected2[1:]:
        exp2 = exp2.unionByName(x)
    exp2 = exp2.localCheckpoint()
    w.csv(exp2, f"{ans}/ext_002/expected.csv", ["object", "business_key"])

    # ---- summaries ------------------------------------------------------------
    summary1 = {"extract_id": "ext_001", "objects": {}}
    for obj, kind, *_ in built["levels"]:
        c = clean[obj]
        summary1["objects"][obj] = dict(
            source_rows=counts1[obj],
            expected_loaded=c.filter("fate = 'CLEAN'").count(),
            rejected_rows=src[obj].count() - c.filter("fate <> 'REJECTED'").count(),
            blocked_rows=c.filter("fate = 'BLOCKED'").count())
    for obj, s in specs.items():
        summary1["objects"][obj] = dict(
            source_rows=counts1[obj], expected_loaded=s.filter("fate = 'CLEAN'").count(),
            rejected_rows=s.filter("fate = 'REJECTED'").count(), blocked_rows=s.filter("fate = 'BLOCKED'").count())
    summary1["defects_by_rule"] = {r["rule_id"] or "NONE (must load)": r["count"]
                                   for r in defects.groupBy("rule_id").count().orderBy("rule_id").collect()}
    summary1["defects_fixed_in_ext_002"] = defects.filter("fixed_in_ext_002").count()
    summary1["defect_rows"] = defects.count()
    summary1["blocked_rows"] = blocked.count()
    w.text(f"{ans}/ext_001/summary.json", json.dumps(summary1, indent=2) + "\n")
    summary2 = {"extract_id": "ext_002", "rows": counts2,
                "expected_actions": {f"{r['object']} {r['expected_action']}": r["count"] for r in
                                     exp2.groupBy("object", "expected_action").count().orderBy("object", "expected_action").collect()}}
    w.text(f"{ans}/ext_002/summary.json", json.dumps(summary2, indent=2) + "\n")
    print(json.dumps({"ext_001": summary1, "ext_002": summary2}, indent=2))
    spark.stop()
    if "://" not in a.out:  # drop the hidden .crc checksum files Hadoop leaves on a local disk
        for dirpath, _, files in os.walk(a.out):
            for f in files:
                if f.endswith(".crc") or f == "_SUCCESS":
                    os.remove(os.path.join(dirpath, f))


if __name__ == "__main__":
    sys.exit(main())
