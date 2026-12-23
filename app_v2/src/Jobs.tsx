import { useEffect, useState } from "react";
import { useSearchParams } from "react-router-dom";
import * as Dialog from "@radix-ui/react-dialog";
import {
  ArrowUpRight,
  Building2,
  ChevronLeft,
  ChevronRight,
  ExternalLink,
  MapPin,
  Search,
  SearchX,
  SlidersHorizontal,
  X,
} from "lucide-react";
import {
  type Job,
  type Results,
  country,
  date,
  fmt,
  label,
  tech,
  useData,
  useMarket,
} from "./data";
import { Attribution, Choice, Intro, Loading, Problem, SkillLink } from "./ui";

const fields: Record<string, string> = {
  search: "Search",
  role: "Job role",
  country: "Country",
  skill: "Skill",
  work_mode: "Work mode",
  city: "City",
  title: "Job title",
  company: "Company",
  seniority: "Seniority",
  employment_type: "Employment type",
  contract_nature: "Contract",
  salary_type: "Salary classification",
  source: "Data source",
  date_from: "Published from",
  date_to: "Published to",
};
const sorts: Record<string, string> = {
  newest: "Newest first",
  oldest: "Oldest first",
  company: "Company A–Z",
  title: "Job title A–Z",
};
const pretty = (k: string, v: string) =>
  k === "country"
    ? country(v)
    : k === "skill"
      ? tech(v)
      : ["search", "title", "company", "city", "date_from", "date_to"].includes(
            k,
          )
        ? v
        : label(v);
function TextFilter({
  name,
  value,
  onChange,
  placeholder,
}: {
  name: string;
  value: string;
  onChange: (value: string) => void;
  placeholder?: string;
}) {
  const [text, setText] = useState(value);
  useEffect(() => {
    setText(value);
  }, [value]);
  useEffect(() => {
    if (text === value) return;
    const id = setTimeout(() => onChange(text), 350);
    return () => clearTimeout(id);
  }, [onChange, text, value]);
  return (
    <input
      type="search"
      aria-label={name}
      placeholder={placeholder || name}
      maxLength={150}
      value={text}
      onChange={(e) => setText(e.target.value)}
    />
  );
}
function Pay({ job: j }: { job: Job }) {
  if (j.excluded) return <>Invalid range excluded</>;
  if (!j.salary_min_raw || !j.salary_max_raw)
    return (
      <>
        {j.salary_type === "unknown"
          ? "Salary unknown"
          : label(j.salary_type) + " salary"}
      </>
    );
  return (
    <>
      {label(j.salary_type)} · {j.salary_currency} {fmt(j.salary_min_raw)} –{" "}
      {fmt(j.salary_max_raw)} {j.salary_period}{" "}
      {(j.salary_currency_assumed || j.salary_period_assumed) &&
        "(units unverified)"}
    </>
  );
}
function Original({ job: j }: { job: Job }) {
  return j.posting_url ? (
    <a className="go" href={j.posting_url} target="_blank" rel="noreferrer">
      Original posting <ExternalLink size={15} />
    </a>
  ) : null;
}
function JobCard({ job: j }: { job: Job }) {
  const title = j.title_raw || "Title unavailable";
  const location =
    [j.city, j.country_code && country(j.country_code)]
      .filter(Boolean)
      .join(", ") || "Location unknown";
  const detail = {
    Company: j.company || "Unknown",
    Location: location,
    Role: label(j.canonical_role),
    "Work mode": label(j.work_mode),
    Seniority: label(j.seniority),
    Employment: label(j.employment_type),
    Contract: label(j.contract_nature),
    Published: date(j.posted_at),
    Salary: <Pay job={j} />,
    Source: <Attribution source={j.source} />,
  };
  const tags = j.skills.map((k) => <SkillLink key={k} name={k} />);
  return (
    <article className="job">
      <div className="row">
        <Dialog.Root>
          <Dialog.Trigger className="job-title">
            {title}
            <ArrowUpRight size={18} />
          </Dialog.Trigger>
          <Dialog.Portal>
            <Dialog.Overlay className="overlay" />
            <Dialog.Content className="drawer">
              <Dialog.Close aria-label="Close details">
                <X />
              </Dialog.Close>
              <Dialog.Title>{title}</Dialog.Title>
              <Dialog.Description>
                {j.source === "demo"
                  ? "Synthetic example for testing. This is not a vacancy."
                  : "Observed posting. Availability may have changed."}
              </Dialog.Description>
              <dl>
                {Object.entries(detail).map(([name, value]) => (
                  <div key={name}>
                    <dt>{name}</dt>
                    <dd>{value}</dd>
                  </div>
                ))}
              </dl>
              <h3>Skills mentioned</h3>
              <div className="tags">
                {tags.length ? tags : "No tracked skills detected."}
              </div>
              <Original job={j} />
            </Dialog.Content>
          </Dialog.Portal>
        </Dialog.Root>
        <span className="published">{date(j.posted_at)}</span>
      </div>
      <div className="byline">
        <span>
          <Building2 />
          {detail.Company}
        </span>
        <span>
          <MapPin />
          {location}
        </span>
        <span className={"mode " + j.work_mode}>
          {j.work_mode === "unknown"
            ? "Work mode unknown"
            : detail["Work mode"]}
        </span>
        {j.seniority !== "unknown" && <span>{detail.Seniority}</span>}
      </div>
      {tags.length > 0 && <div className="tags">{tags}</div>}
      <div className="row source">
        <span>
          <Pay job={j} />
        </span>
        <div className="flex items-center flex-wrap gap-4">
          <Attribution source={j.source} />
          <Original job={j} />
        </div>
      </div>
    </article>
  );
}
export default function Jobs() {
  const { snap, summary } = useMarket();
  const [params, setParams] = useSearchParams();
  const [advanced, setAdvanced] = useState(false);
  const value = (key: string) => params.get(key) ?? "";
  const page = Number(value("page") || 1);
  const size = Number(value("size") || 15);
  const filters = Array.from(params).filter(([k]) => Object.hasOwn(fields, k));
  function change(key: string, v: string) {
    const next = new URLSearchParams(params);
    if (key !== "page") next.delete("page");
    if (key === "country") next.delete("city");
    if (v) next.set(key, v);
    else next.delete(key);
    setParams(next, { replace: key !== "page" });
    if (key === "page") window.scrollTo(0, 0);
  }
  const cities = useData<string[]>(
    "cities?country=" + encodeURIComponent(value("country")),
    advanced,
  );
  const invalid = !!(value("date_to") && value("date_from") > value("date_to"));
  const { data, error, refetch } = useData<Results>("jobs?" + params, !invalid);
  function control(k: string) {
    const name = fields[k];
    const options =
      k === "city"
        ? cities.data || []
        : k === "skill"
          ? summary.ranking.map((r) => r.skill_key)
          : summary.options[k];
    return (
      <Choice
        key={k}
        name={name}
        options={options}
        value={value(k)}
        onChange={(v) => change(k, v)}
        format={(v) => pretty(k, v)}
        placeholder={name}
        disabled={k === "city" && cities.isPending}
      />
    );
  }
  const pages = Math.max(1, Math.ceil((data?.total || 0) / size));
  return (
    <>
      <Intro title="Job explorer">
        {snap.demo
          ? "Synthetic examples for testing. These are not real vacancies."
          : "Browse observed postings. Check the original source for current availability."}
      </Intro>
      <section className="panel filters" aria-label="Job filters">
        <div className="search">
          <Search size={21} />
          <TextFilter
            name="Search jobs"
            placeholder="Search jobs, companies or technologies..."
            value={value("search")}
            onChange={(v) => change("search", v)}
          />
        </div>
        <div className="toolbar">
          {["role", "country", "skill", "work_mode"].map(control)}
          <button
            className="btn"
            aria-expanded={advanced}
            onClick={() => setAdvanced(!advanced)}
          >
            <SlidersHorizontal size={17} />
            {advanced ? "Fewer filters" : "More filters"}
          </button>
        </div>
        {advanced && (
          <div className="advanced">
            {Object.keys(fields)
              .slice(5)
              .map((k) => (
                <div key={k}>
                  <span>{fields[k]}</span>
                  {k.startsWith("date") ? (
                    <input
                      type="date"
                      aria-label={fields[k]}
                      value={value(k)}
                      onChange={(e) => change(k, e.target.value)}
                    />
                  ) : ["title", "company"].includes(k) ? (
                    <TextFilter
                      name={fields[k]}
                      value={value(k)}
                      onChange={(v) => change(k, v)}
                    />
                  ) : (
                    control(k)
                  )}
                </div>
              ))}
            {cities.error && (
              <Problem error={cities.error} retry={cities.refetch} />
            )}
          </div>
        )}
        {filters.length > 0 && (
          <div className="chips">
            {filters.map(([k, v]) => (
              <button key={k} onClick={() => change(k, "")}>
                {fields[k]} · {pretty(k, v)}
                <X size={14} />
              </button>
            ))}
            <button onClick={() => setParams({})}>Clear all filters</button>
          </div>
        )}
      </section>
      <div className="row results">
        <h2 aria-live="polite">
          {data
            ? fmt(data.total) + (data.total === 1 ? " posting" : " postings")
            : "Results"}
        </h2>
        <Choice
          name="Sort by"
          options={Object.keys(sorts)}
          value={value("sort") || "newest"}
          onChange={(v) => change("sort", v)}
          format={(v) => sorts[v]}
        />
      </div>
      {invalid ? (
        <p role="alert">Choose an end date on or after the start date.</p>
      ) : error ? (
        <>
          <Problem error={error} retry={refetch} />
          <button className="btn" onClick={() => setParams({})}>
            Reset search
          </button>
        </>
      ) : !data ? (
        <Loading />
      ) : !data.items.length ? (
        <div className="panel empty">
          <SearchX />
          <h3>No postings found</h3>
          <p>Try a broader search or remove a filter.</p>
          <button className="btn" onClick={() => setParams({})}>
            Reset search
          </button>
        </div>
      ) : (
        <>
          <div className="panel jobs">
            {data.items.map((j) => (
              <JobCard job={j} key={j.posting_key} />
            ))}
          </div>
          <div className="row pagination">
            <div className="flex items-center gap-2">
              <Choice
                name="Rows per page"
                options={["10", "15", "25", "50"]}
                value={String(size)}
                onChange={(v) => change("size", v)}
              />{" "}
              per page
            </div>
            <div className="flex items-center gap-3">
              <button
                aria-label="Previous page"
                className="btn"
                disabled={page <= 1}
                onClick={() => change("page", String(page - 1))}
              >
                <ChevronLeft size={18} />
              </button>
              {page} of {pages}
              <button
                aria-label="Next page"
                className="btn"
                disabled={page >= pages}
                onClick={() => change("page", String(page + 1))}
              >
                <ChevronRight size={18} />
              </button>
            </div>
          </div>
        </>
      )}
    </>
  );
}
