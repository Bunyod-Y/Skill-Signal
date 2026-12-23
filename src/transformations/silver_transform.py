"""Bronze -> Silver transformation for SkillSignal (Phase 6).

Pure, source-driven transformation: VARIANT extraction with explicit typing,
title/company normalization, rule-based classification (canonical role via
metadata.role_aliases, seniority, work mode, employment type), location
standardization, salary typing (disclosed/predicted/unknown with currency and
period assumption flags), data-quality rules, and rule-based skill extraction
via metadata.skill_dictionary word-boundary regexes.

Design constraints (docs/data-contracts.md sections 3 and 3.1):
- Bronze payloads are never modified (read-only input).
- Missing information is preserved as NULL / *_confidence 0.0 / 'unknown';
  nothing is fabricated (no default 'mid' seniority, no guessed currency).
- Quarantine decisions per record; quarantined records never enter Silver.
- Salary currency/period are endpoint-derived ASSUMPTIONS and flagged; no
  conversions or annualization are ever performed.
- Vacancy closure is never inferred; source_status stays 'observed'.
- Remotive is not implemented yet (source disabled, bronze empty); any
  non-adzuna bronze rows are counted and skipped, never silently dropped.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# --- endpoint-derived maps (documented assumptions, data-contracts.md 3.1) ---
COUNTRY_CODE_MAP = {"gb": "GB", "de": "DE", "fr": "FR", "nl": "NL", "pl": "PL"}
COUNTRY_CURRENCY_MAP = {"gb": "GBP", "de": "EUR", "fr": "EUR", "nl": "EUR", "pl": "PLN"}

# city tokens that carry no city information (observed: 'UK' x12 in smoke data)
VAGUE_CITY_TOKENS = ("uk", "united kingdom", "gb", "great britain", "europe", "remote", "anywhere")

# --- rule-based classification heuristics (data-contracts.md 3.1) ---
# Title regex only: an unspecified seniority stays 'unknown' (never 'mid').
SENIORITY_RULES = (
    ("principal", r"\b(principal|staff|distinguished)\b"),
    ("lead", r"\b(lead(er)?|manager|head of|chief)\b"),
    ("senior", r"\b(senior|snr|sr\.?)\b"),
    ("junior", r"\b(junior|graduate|trainee|intern|entry[- ]level)\b"),
)
# Title + cleaned description; 'hybrid' wins when both hybrid and remote appear.
WORK_MODE_RULES = (
    ("hybrid", r"\bhybrid\b"),
    ("remote", r"\b(remote|work(ing)? from home|wfh)\b"),
    ("onsite", r"\b(on[- ]?site|office[- ]based|in[- ]office)\b"),
)
RULE_CONFIDENCE = 0.8          # regex hit on title/description text
ROLE_MATCH_CONFIDENCE = 0.9    # role alias found in title
ROLE_UNMATCHED_CONFIDENCE = 0.1

# quarantine threshold (data-contracts.md section 4: absurd, not just outlier)
SALARY_ABSURD_BOUND = 100_000_000.0

EMPLOYMENT_MAP = {"full_time": "full_time", "part_time": "part_time"}
CONTRACT_MAP = {"permanent": "permanent", "contract": "contract"}

# Final Silver schema order (must match the DDL in sql/04_silver_tables.sql)
SILVER_COLUMNS = [
    "posting_key", "source", "source_job_id", "country", "posting_url",
    "title_raw", "title_norm", "company_raw", "company_norm",
    "canonical_role", "role_match_method", "role_confidence",
    "seniority", "seniority_confidence", "work_mode", "work_mode_confidence",
    "employment_type", "contract_nature", "country_code", "city",
    "location_area", "location_raw", "latitude", "longitude",
    "source_category", "posted_at", "salary_min_raw", "salary_max_raw",
    "salary_currency", "salary_currency_assumed", "salary_period",
    "salary_period_assumed", "salary_type", "skills", "dq_flags",
    "dedup_candidate_key", "first_seen_at", "last_seen_at",
    "last_observed_run_id", "observation_count", "source_status",
    "payload_hash", "bronze_run_id", "valid_from", "updated_at",
]
SKILLS_COLUMNS = ["posting_key", "skill_key", "display_name", "category",
                   "matched_in", "payload_hash", "extracted_at"]
QUARANTINE_COLUMNS = ["posting_key", "source", "reason_code", "details",
                      "payload", "payload_hash", "bronze_run_id",
                      "quarantined_at", "review_status"]


def _vget(path: str, sql_type: str):
    """Typed VARIANT extraction from the bronze payload envelope."""
    return F.expr(f"variant_get(payload, '{path}', '{sql_type}')")


def _mapped(col, mapping):
    """Case-style lookup from a dict of literals; NULL key -> NULL (never guessed)."""
    pairs = []
    for k, v in mapping.items():
        pairs += [F.lit(k), F.lit(v)]
    return F.element_at(F.create_map(*pairs), col)


def _norm(col):
    """lowercase, trim, collapse internal whitespace; NULL preserved."""
    return F.lower(F.trim(F.regexp_replace(col, "\\s+", " ")))


def latest_bronze_versions(bronze_df: DataFrame) -> DataFrame:
    """Latest envelope row per posting_key + posting-level first_seen_at.

    posting_key (approved identity contract):
      adzuna: 'adzuna:{country}:{id}' (country from request_context)
      remotive: 'remotive:{id}'
    Latest = max(ingested_at), tie-break max(payload_hash) for determinism.
    """
    country = F.expr("variant_get(request_context, '$.country', 'string')")
    payload_id = F.expr("variant_get(payload, '$.id', 'string')")
    key = (
        F.when(bronze_df["source"] == "adzuna",
               F.concat(F.lit("adzuna:"), country, F.lit(":"), payload_id))
        .otherwise(F.concat(F.lit("remotive:"), payload_id))
    )
    d = bronze_df.withColumn("posting_key", key).withColumn("request_country", country)
    w_order = Window.partitionBy("posting_key").orderBy(
        F.col("ingested_at").desc(), F.col("payload_hash").desc())
    w_posting = Window.partitionBy("posting_key")
    d = (d.withColumn("_rn", F.row_number().over(w_order))
          .withColumn("first_seen_at", F.min("ingested_at").over(w_posting)))
    return d.filter(F.col("_rn") == 1).drop("_rn")


def extract_adzuna(latest_df: DataFrame) -> DataFrame:
    """Explicit VARIANT extraction into typed columns (no business logic yet)."""
    d = latest_df.filter(F.col("source") == "adzuna")
    return d.select(
        F.col("posting_key"),
        F.col("first_seen_at"),
        F.col("ingested_at").alias("envelope_ingested_at"),
        F.col("run_id").alias("bronze_run_id"),
        F.col("payload"),
        F.col("payload_hash"),
        F.col("request_country"),
        F.lit("adzuna").alias("source"),
        _vget("$.id", "string").alias("source_job_id"),
        F.col("request_country").alias("country"),
        _vget("$.redirect_url", "string").alias("posting_url"),
        _vget("$.title", "string").alias("title_raw"),
        _vget("$.company.display_name", "string").alias("company_raw"),
        _vget("$.location.display_name", "string").alias("location_raw"),
        _vget("$.location.area", "array<string>").alias("location_area"),
        _vget("$.latitude", "double").alias("latitude"),
        _vget("$.longitude", "double").alias("longitude"),
        _vget("$.category.tag", "string").alias("source_category"),
        _vget("$.created", "string").alias("created_str"),
        _vget("$.salary_min", "double").alias("salary_min_raw"),
        _vget("$.salary_max", "double").alias("salary_max_raw"),
        _vget("$.salary_is_predicted", "string").alias("salary_predicted_str"),
        _vget("$.contract_time", "string").alias("contract_time"),
        _vget("$.contract_type", "string").alias("contract_type"),
        _vget("$.description", "string").alias("description"),
    )


def normalize_and_classify(d: DataFrame) -> DataFrame:
    """Normalization + rule-based classification + typed business columns."""
    d = d.withColumn("title_norm", _norm(F.col("title_raw")))
    d = d.withColumn("company_norm", _norm(F.col("company_raw")))
    # matching text: title (full) + description cleaned of tags, whitespace collapsed
    desc_clean = F.lower(F.trim(F.regexp_replace(
        F.regexp_replace(F.coalesce(F.col("description"), F.lit("")), "<[^>]*>", " "),
        "\\s+", " ")))
    d = d.withColumn("title_match_text", F.col("title_norm"))
    d = d.withColumn("desc_match_text", desc_clean)

    # posted_at: observed strict ISO-8601Z. try_to_timestamp (not to_timestamp):
    # ANSI-mode casts RAISE on malformed input; the BAD_TIMESTAMP quarantine
    # rule requires NULL instead.
    d = d.withColumn("posted_at", F.coalesce(
        F.try_to_timestamp(F.col("created_str")),
        F.try_to_timestamp(F.col("created_str"),
                            F.lit("yyyy-MM-dd'T'HH:mm:ss[.SSS]'Z'"))))

    # location standardization: country from endpoint, city from display_name
    # (country-only tokens like 'UK' carry no city -> NULL + LOCATION_VAGUE)
    city_first = F.trim(F.split(F.coalesce(F.col("location_raw"), F.lit("")), ",")[0])
    city = (F.when(F.col("location_raw").isNull(), F.lit(None).cast("string"))
              .when(F.length(city_first) == 0, F.lit(None).cast("string"))
              .when(F.lower(city_first).isin(list(VAGUE_CITY_TOKENS)), F.lit(None).cast("string"))
              .otherwise(city_first))
    d = d.withColumn("city", city)
    d = d.withColumn("country_code", _mapped(F.col("request_country"), COUNTRY_CODE_MAP))

    # seniority (title regex only; unspecified stays 'unknown' - never fabricated 'mid')
    sen = None
    for value, pattern in SENIORITY_RULES:
        cond = F.col("title_match_text").rlike(pattern)
        sen = F.when(cond, F.lit(value)) if sen is None else sen.when(cond, F.lit(value))
    d = d.withColumn("seniority", sen.otherwise(F.lit("unknown")))
    d = d.withColumn("seniority_confidence",
                    F.when(F.col("seniority") != "unknown", F.lit(RULE_CONFIDENCE))
                     .otherwise(F.lit(0.0)))

    # work mode (title + cleaned description; hybrid wins over remote when both)
    both = F.concat_ws(" ", F.col("title_match_text"), F.col("desc_match_text"))
    wm = None
    for value, pattern in WORK_MODE_RULES:
        cond = both.rlike(pattern)
        wm = F.when(cond, F.lit(value)) if wm is None else wm.when(cond, F.lit(value))
    d = d.withColumn("work_mode", wm.otherwise(F.lit("unknown")))
    d = d.withColumn("work_mode_confidence",
                    F.when(F.col("work_mode") != "unknown", F.lit(RULE_CONFIDENCE))
                     .otherwise(F.lit(0.0)))

    # employment type / contract nature (source-declared; unknown preserved)
    d = d.withColumn("employment_type",
                    F.coalesce(_mapped(F.col("contract_time"), EMPLOYMENT_MAP), F.lit("unknown")))
    d = d.withColumn("contract_nature",
                    F.coalesce(_mapped(F.col("contract_type"), CONTRACT_MAP), F.lit("unknown")))

    # salary typing: 'disclosed'/'predicted'/'unknown'; the flag arrives as JSON
    # string "0"/"1"; bounds arrive as int or float; nothing is ever converted
    predicted = (F.when(F.col("salary_predicted_str") == "1", F.lit(True))
                   .when(F.col("salary_predicted_str") == "0", F.lit(False))
                   .otherwise(F.lit(None).cast("boolean")))
    has_bounds = F.col("salary_min_raw").isNotNull() & F.col("salary_max_raw").isNotNull()
    salary_type = (F.when(~has_bounds, F.lit("unknown"))
                   .when(predicted == F.lit(True), F.lit("predicted"))
                   .when(predicted == F.lit(False), F.lit("disclosed"))
                   .otherwise(F.lit("unknown")))  # bounds but flag unparseable: no guess
    currency = _mapped(F.col("request_country"), COUNTRY_CURRENCY_MAP)
    d = d.withColumn("salary_currency", currency)
    d = d.withColumn("salary_currency_assumed", currency.isNotNull())
    d = d.withColumn("salary_period", F.when(currency.isNotNull(), F.lit("annual")))
    d = d.withColumn("salary_period_assumed", currency.isNotNull())
    d = d.withColumn("salary_type", salary_type)
    d = d.withColumn("dedup_candidate_key", F.md5(F.concat_ws("|",
        F.col("title_norm"), F.coalesce(F.col("company_norm"), F.lit("")),
        F.coalesce(F.col("country_code"), F.col("request_country"), F.lit("")))))
    return d


def apply_dq_rules(d: DataFrame) -> DataFrame:
    """Quarantine decision (docs/data-contracts.md section 4).

    Exclusion reasons in priority order; details lists everything triggered.
    Only genuinely invalid records are excluded; everything else is kept with
    dq_flags.
    """
    bad_title = F.col("title_raw").isNull() | (F.length(F.trim(F.col("title_raw"))) <= 2)
    bad_ts = F.col("posted_at").isNull()
    bad_url = F.col("posting_url").isNull() | (F.length(F.trim(F.col("posting_url"))) == 0)
    smin, smax = F.col("salary_min_raw"), F.col("salary_max_raw")
    absurd = ((smin < 0) | (smax < 0)
              | (smin > F.lit(SALARY_ABSURD_BOUND)) | (smax > F.lit(SALARY_ABSURD_BOUND)))
    reason = (F.when(bad_title, F.lit("INVALID_TITLE"))
                .when(bad_ts, F.lit("BAD_TIMESTAMP"))
                .when(bad_url, F.lit("MISSING_URL"))
                .when(absurd, F.lit("SALARY_ABSURD"))
                .otherwise(F.lit(None).cast("string")))
    d = d.withColumn("quarantine_reason", reason)
    d = d.withColumn("quarantine_details", F.concat_ws(", ", F.array_compact(F.array(
        F.when(bad_title, F.lit("INVALID_TITLE")),
        F.when(bad_ts, F.lit("BAD_TIMESTAMP")),
        F.when(bad_url, F.lit("MISSING_URL")),
        F.when(absurd, F.lit("SALARY_ABSURD"))))))
    return d


def classify_roles(d: DataFrame, aliases_df: DataFrame) -> DataFrame:
    """canonical_role via role_aliases substring match on the title.

    Longest matching alias wins; ties broken by canonical_role for
    determinism. Unmatched postings are KEPT with role_confidence 0.1 and a
    ROLE_UNMATCHED dq flag (never dropped).
    """
    a = (aliases_df.filter(F.col("active"))
         .select(F.lower(F.trim(F.col("alias"))).alias("alias_norm"), "canonical_role")
         .withColumn("alias_len", F.length("alias_norm")))
    m = (d.select("posting_key", "title_match_text").distinct()
         .join(a, F.expr("instr(title_match_text, alias_norm)") > 0))
    chosen = (m.groupBy("posting_key")
              .agg(F.max(F.struct(F.col("alias_len"), F.col("canonical_role"))).alias("best"))
              .select("posting_key", F.col("best.canonical_role").alias("canonical_role")))
    d = d.join(chosen, "posting_key", "left")
    d = d.withColumn("role_match_method",
                    F.when(F.col("canonical_role").isNotNull(), F.lit("alias_in_title")))
    d = d.withColumn("role_confidence",
                    F.when(F.col("canonical_role").isNotNull(), F.lit(ROLE_MATCH_CONFIDENCE))
                     .otherwise(F.lit(ROLE_UNMATCHED_CONFIDENCE)))
    return d


def extract_skills(d: DataFrame, dictionary_df: DataFrame, now) -> DataFrame:
    """Rule-based skill extraction: word-boundary regexes on title + cleaned
    description. Limitation (documented): Adzuna search descriptions are
    truncated to ~500 chars, so matches cover a bounded excerpt only.
    """
    sd = dictionary_df.filter(F.col("active")).select(
        "skill_key", "display_name", "category", "regex_pattern")
    base = d.select("posting_key", "payload_hash", "title_match_text", "desc_match_text")
    t_hit = F.expr("title_match_text rlike regex_pattern")
    d_hit = F.expr("desc_match_text rlike regex_pattern")
    return (base.join(sd, t_hit | d_hit)
            .select(
                "posting_key", "skill_key", "display_name", "category", "payload_hash",
                F.when(t_hit & d_hit, F.lit("title_and_description"))
                 .when(t_hit, F.lit("title"))
                 .otherwise(F.lit("description")).alias("matched_in"),
                F.lit(now).cast("timestamp").alias("extracted_at")))


def build_silver_sources(spark, target, run_id=None, now=None):
    """Build the three Silver source DataFrames from Bronze + metadata.

    Returns dict: silver (valid rows, SILVER_COLUMNS order), quarantine,
    skills (SKILLS_COLUMNS order), stats. Read-only w.r.t. Bronze.
    """
    from datetime import datetime, timezone
    if now is None:
        now = datetime.now(timezone.utc)

    bronze = spark.table(target.bronze_tables["adzuna"])
    if run_id is not None:
        bronze = bronze.filter(F.col("run_id") == run_id)
    if bronze.isEmpty():
        raise ValueError("No bronze rows to process for the given run_id/tables.")
    latest = latest_bronze_versions(bronze)
    skipped_sources = latest.filter(F.col("source") != "adzuna")
    d = extract_adzuna(latest)
    d = normalize_and_classify(d)
    d = apply_dq_rules(d)
    d = classify_roles(d, spark.table(f"{target.metadata_schema}.role_aliases"))

    # keep-flags (after role classification: ROLE_UNMATCHED needs its result)
    company = F.col("company_raw")
    missing_company = company.isNull() | (F.length(F.trim(company)) == 0)
    smin, smax = F.col("salary_min_raw"), F.col("salary_max_raw")
    has_bounds = smin.isNotNull() & smax.isNotNull()
    outlier = has_bounds & ~((smin > F.lit(0)) & (smin <= smax))
    vague = F.col("city").isNull() | F.col("country_code").isNull()
    d = d.withColumn("dq_flags", F.array_compact(F.array(
        F.when(missing_company, F.lit("MISSING_COMPANY")),
        F.when(F.col("canonical_role").isNotNull(), F.lit(None).cast("string"))
               .otherwise(F.lit("ROLE_UNMATCHED")),
        F.when(outlier, F.lit("SALARY_OUTLIER")),
        F.when(vague, F.lit("LOCATION_VAGUE")))))

    # observations: recompute (never increment) from metadata.posting_observations.
    # An observation counts for the current version when recorded after the
    # version's envelope landed, from a different run (runner never emits both
    # events for the same posting in one run).
    po = spark.table(f"{target.metadata_schema}.posting_observations")
    env = d.select("posting_key", "envelope_ingested_at", "bronze_run_id")
    obs_counts = (env.join(po, "posting_key")
        .filter((po["run_id"] != env["bronze_run_id"])
                & (po["observed_at"] >= env["envelope_ingested_at"]))
        .groupBy("posting_key")
        .agg(F.count_distinct("run_id").alias("po_n"),
             F.max("observed_at").alias("po_last"),
             F.max_by("run_id", "observed_at").alias("po_run")))
    d = d.join(obs_counts.select("posting_key", "po_n", "po_last", "po_run"),
               "posting_key", "left")
    d = (d.withColumn("observation_count",
                      (F.lit(1) + F.coalesce(F.col("po_n"), F.lit(0))).cast("int"))
          .withColumn("last_seen_at", F.coalesce(F.col("po_last"), F.col("envelope_ingested_at")))
          .withColumn("last_observed_run_id", F.coalesce(F.col("po_run"), F.col("bronze_run_id")))
          .withColumn("valid_from", F.col("envelope_ingested_at"))
          .withColumn("updated_at", F.lit(now).cast("timestamp"))
          .withColumn("source_status", F.lit("observed")))

    valid = d.filter(F.col("quarantine_reason").isNull())
    skills_rows = extract_skills(valid, spark.table(f"{target.metadata_schema}.skill_dictionary"), now)
    skills_arr = (skills_rows.groupBy("posting_key")
                  .agg(F.sort_array(F.collect_set("skill_key")).alias("skills")))
    valid = valid.join(skills_arr, "posting_key", "left") \
                .withColumn("skills", F.coalesce(F.col("skills"), F.array().cast("array<string>")))

    silver = valid.select(*SILVER_COLUMNS)
    quarantine = (d.filter(F.col("quarantine_reason").isNotNull())
        .select(F.col("posting_key"), F.col("source"),
                F.col("quarantine_reason").alias("reason_code"),
                F.col("quarantine_details").alias("details"),
                F.col("payload"), F.col("payload_hash"), F.col("bronze_run_id"),
                F.lit(now).cast("timestamp").alias("quarantined_at"),
                F.lit("pending").alias("review_status")))

    stats = {
        "valid": silver.count(),
        "quarantined": quarantine.count(),
        "quarantine_by_reason": {r["reason_code"]: r["n"] for r in
                                  quarantine.groupBy("reason_code").count().withColumnRenamed("count", "n").collect()},
        "skills_rows": skills_rows.count(),
        "skipped_non_adzuna": skipped_sources.count(),
    }
    return {"silver": silver, "quarantine": quarantine, "skills": skills_rows,
            "stats": stats}