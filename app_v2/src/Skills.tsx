import { useSelection } from "./data";
import { BriefcaseBusiness, ScanSearch, Layers3 } from "lucide-react";
import {
  category,
  country,
  fmt,
  label,
  pct,
  sum,
  useData,
  useMarket,
  type Analytics,
  type Comparison,
} from "./data";
import { Choice, Intro, Loading, Problem, SkillNote, Stat } from "./ui";
import { Bars, Pairs } from "./Rankings";
export default function Skills() {
  const { snap, summary } = useMarket();
  const { ranking, coverage } = summary;
  const categories = [...new Set(ranking.map((r) => category(r.skill_key)))];
  const [filter, setFilter] = useSelection("category", categories);
  const [dim, setDim] = useSelection(
    "by",
    ["country_code", "canonical_role"],
    "country_code",
  );
  const matched = sum(coverage, "postings_with_skills");
  const analytics = useData<Analytics>("analytics");
  const comparison = useData<Comparison>("comparison?dimension=" + dim);
  return (
    <>
      <Intro title="Skill intelligence">
        See how often employers mention each technology and which skills appear
        together.
      </Intro>
      <div className="stats">
        <Stat
          icon={BriefcaseBusiness}
          name="Observed postings"
          value={fmt(snap.total)}
        />
        <Stat
          icon={Layers3}
          name="Distinct skills"
          value={ranking.length}
          tone="blue"
        />
        <Stat
          icon={ScanSearch}
          name="Skill extraction coverage"
          value={
            pct(matched, snap.total) + " · " + matched + " of " + snap.total
          }
          tone="green"
        />
      </div>
      <div className="panels">
        <section className="panel">
          <div className="row">
            <h2>Skill demand</h2>
            <Choice
              name="Skill category"
              placeholder="All categories"
              options={categories}
              value={filter}
              onChange={setFilter}
              format={(v) => v}
            />
          </div>
          <p>
            Distinct postings per skill and share of all {fmt(snap.total)}.
            Select a skill to see jobs.
          </p>
          <Bars
            rows={ranking.filter(
              (r) => !filter || category(r.skill_key) === filter,
            )}
            total={snap.total}
          />
        </section>
        <section className="panel">
          <h2>Skill combinations</h2>
          <p>Distinct postings mentioning both skills, up to 20 pairs.</p>
          {analytics.error ? (
            <Problem error={analytics.error} retry={analytics.refetch} />
          ) : analytics.data ? (
            <Pairs pairs={analytics.data.pairs} />
          ) : (
            <Loading />
          )}
        </section>
      </div>
      <SkillNote />
      <section className="panel section">
        <div className="row">
          <h2>Compare demand</h2>
          <Choice
            name="Compare by"
            options={["country_code", "canonical_role"]}
            value={dim}
            onChange={setDim}
            format={(v) => (v === "country_code" ? "By country" : "By role")}
          />
        </div>
        {comparison.error ? (
          <Problem error={comparison.error} retry={comparison.refetch} />
        ) : !comparison.data ? (
          <Loading />
        ) : comparison.data.totals.length < 2 ? (
          <p>
            Comparison needs at least two{" "}
            {dim === "country_code" ? "countries" : "roles"}. This sample covers{" "}
            {comparison.data.totals
              .map((t) =>
                dim === "country_code"
                  ? country(t.dim_value)
                  : label(t.dim_value),
              )
              .join(", ") || "no groups"}
            .
          </p>
        ) : (
          <div className="panels">
            {comparison.data.totals.map((g) => (
              <section key={g.dim_value}>
                <h3>
                  {dim === "country_code"
                    ? country(g.dim_value)
                    : label(g.dim_value)}{" "}
                  · {fmt(g.postings)} postings
                </h3>
                <Bars
                  rows={comparison.data!.skills.filter(
                    (r) => r.dim_value === g.dim_value,
                  )}
                  total={g.postings}
                />
              </section>
            ))}
          </div>
        )}
      </section>
    </>
  );
}
