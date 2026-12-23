import { createContext, useContext } from "react";
import { useQuery } from "@tanstack/react-query";
import { useSearchParams } from "react-router-dom";

export function useSelection(key: string, options: string[], fallback = "") {
  const [params, update] = useSearchParams();
  const v = params.get(key) || "";
  function select(value: string) {
    const next = new URLSearchParams(params);
    if (value) next.set(key, value);
    else next.delete(key);
    update(next, { replace: true });
  }
  return [options.includes(v) ? v : fallback, select] as const;
}

export interface Snapshot {
  id: string;
  pin: string;
  published: string;
  built: string;
  demo: boolean;
  total: number;
  initials: string;
}
export interface Coverage {
  source: string;
  country_code: string | null;
  postings_observed: number;
  postings_new_in_snapshot: number;
  distinct_companies: number;
  postings_with_skills: number;
  postings_without_skills: number;
  postings_salary_disclosed: number;
  postings_salary_predicted: number;
  postings_salary_unknown: number;
  postings_salary_excluded_from_stats: number;
  first_posted_at: string | null;
  last_posted_at: string | null;
  last_ingested_at: string | null;
  last_observed_at: string | null;
}
export interface Rank {
  skill_key: string;
  postings_with_skill: number;
}
export const dimensions = {
  work_mode: "Work mode",
  role: "Role",
  country: "Country",
  seniority: "Seniority",
  employment_type: "Employment type",
};
export type Dimension = keyof typeof dimensions;
export interface Summary {
  companies: number;
  remote: number;
  options: Record<string, string[]>;
  groups: (Record<Dimension, string | null> & { postings: number })[];
  coverage: Coverage[];
  ranking: Rank[];
}
export interface Analytics {
  trend: { posted_date: string | null; postings: number; companies: number }[];
  pairs: { skill_1: string; skill_2: string; postings_together: number }[];
}
export interface Comparison {
  skills: (Rank & { dim_value: string | null })[];
  totals: { dim_value: string | null; postings: number }[];
}
interface Pay {
  salary_type: string;
  salary_currency: string | null;
  salary_period: string | null;
  salary_currency_assumed: boolean;
  salary_period_assumed: boolean;
}
export interface Salary {
  groups: (Pay & { postings: number })[];
  verified: {
    salary_currency: string;
    salary_period: string;
    country_code: string;
    role: string;
    postings: number;
    min_salary: number;
    max_salary: number;
    avg_min: number;
    avg_max: number;
    median_min: number;
    median_max: number;
  }[];
}
export interface Job extends Pay {
  posting_key: string;
  title_raw: string | null;
  company: string | null;
  canonical_role: string | null;
  country_code: string | null;
  city: string | null;
  seniority: string;
  work_mode: string;
  employment_type: string;
  contract_nature: string;
  posted_at: string | null;
  skills: string[];
  source: string;
  posting_url: string | null;
  salary_min_raw: number | null;
  salary_max_raw: number | null;
  excluded: boolean;
}
export interface Results {
  total: number;
  items: Job[];
}

export const Market = createContext<{
  snap: Snapshot;
  summary: Summary;
} | null>(null);
export function useMarket() {
  const context = useContext(Market);
  if (!context) throw new Error("Missing market context");
  return context;
}
export async function request<T>(
  path: string,
  signal: AbortSignal,
  pin?: string,
): Promise<T> {
  const res = await fetch("/api/" + path, {
    signal,
    headers: pin ? { "X-Snapshot": pin } : {},
  });
  if (!res.ok) throw new Error(String(res.status));
  return res.json();
}
export function useData<T>(path: string, enabled = true) {
  const { snap } = useMarket();
  return useQuery({
    queryKey: [snap.pin, path],
    queryFn: ({ signal }) => request<T>(path, signal, snap.pin),
    enabled,
  });
}
export function sum(rows: Coverage[], k: keyof Coverage) {
  return rows.reduce((n, r) => n + Number(r[k]), 0);
}
export function windowDates(rows: Coverage[]) {
  const first = rows
    .map((r) => r.first_posted_at)
    .filter(Boolean)
    .sort()[0];
  const last = rows
    .map((r) => r.last_posted_at)
    .filter(Boolean)
    .sort()
    .at(-1);
  if (!first || !last) return "Unknown";
  return new Intl.DateTimeFormat("en-US", {
    month: "short",
    day: "numeric",
    year: "numeric",
    timeZone: "UTC",
  }).formatRange(new Date(first.slice(0, 10)), new Date(last.slice(0, 10)));
}
export function date(value?: string | null, withTime = false) {
  if (!value) return "Unknown";
  return new Intl.DateTimeFormat("en-US", {
    month: "short",
    day: "numeric",
    year: "numeric",
    timeZone: "UTC",
    ...(withTime
      ? { hour: "numeric", minute: "2-digit", timeZoneName: "short" }
      : {}),
  }).format(
    new Date(
      withTime
        ? /(Z|[+-]\d\d:\d\d)$/.test(value)
          ? value
          : value + "Z"
        : value.slice(0, 10),
    ),
  );
}
export const fmt = (n: number) =>
  n.toLocaleString("en-US", { maximumFractionDigits: 2 });
export const pct = (n: number, total: number) =>
  total ? Number(((100 * n) / total).toFixed(1)) + "%" : "—";
const skillMap: Record<string, [string, string]> = {
  sql: ["SQL", "Language"],
  python: ["Python", "Language"],
  azure: ["Azure", "Cloud"],
  dbt: ["dbt", "Data platform"],
  databricks: ["Databricks", "Data platform"],
  spark: ["Apache Spark", "Data platform"],
  snowflake: ["Snowflake", "Data platform"],
  kafka: ["Apache Kafka", "Data platform"],
  aws: ["AWS", "Cloud"],
  gcp: ["GCP", "Cloud"],
  airflow: ["Apache Airflow", "Orchestration"],
  docker: ["Docker", "DevOps"],
  kubernetes: ["Kubernetes", "DevOps"],
  terraform: ["Terraform", "DevOps"],
  git: ["Git", "DevOps"],
};
export const category = (key: string) => skillMap[key]?.[1] ?? "Other";
export const label = (value?: string | null) =>
  value?.replaceAll("_", " ").replace(/\b\w/g, (c) => c.toUpperCase()) ||
  "Unknown";
export const tech = (key: string) => skillMap[key]?.[0] ?? label(key);
const regions = new Intl.DisplayNames(["en"], { type: "region" });
export const country = (code?: string | null) =>
  code && /^[A-Z]{2}$/.test(code)
    ? (regions.of(code) ?? code)
    : code || "Unknown";
export function jobsUrl(params: Record<string, string>) {
  const query = new URLSearchParams(
    Object.entries(params).filter(([, v]) => v),
  ).toString();
  return "/jobs" + (query ? "?" + query : "");
}
