import {
  BadgeCheck,
  ChartNoAxesCombined,
  CircleHelp,
  FileLock2,
  PieChart,
} from "lucide-react";
import {
  country,
  fmt,
  label,
  pct,
  sum,
  useData,
  useMarket,
  type Salary,
} from "./data";
import { Go, Intro, Loading, Note, Problem, Stat } from "./ui";

export default function Salaries() {
  const {
    summary: { coverage },
    snap,
  } = useMarket();
  const { data, error, refetch } = useData<Salary>("salaries");
  const disclosed = sum(coverage, "postings_salary_disclosed"),
    predicted = sum(coverage, "postings_salary_predicted"),
    unknown = sum(coverage, "postings_salary_unknown"),
    excluded = sum(coverage, "postings_salary_excluded_from_stats");
  return (
    <>
      <Intro title="Salary intelligence">
        Understand what employers disclose and how much of the sample supports a
        comparison.
      </Intro>
      <div className="stats">
        <Stat
          name="Disclosed salaries"
          value={fmt(disclosed)}
          icon={BadgeCheck}
          tone="green"
        />
        <Stat
          name="Predicted salaries"
          value={fmt(predicted)}
          icon={ChartNoAxesCombined}
        />
        <Stat
          name="Unknown salaries"
          value={fmt(unknown)}
          icon={CircleHelp}
          tone="blue"
        />
        <Stat
          name="Salary coverage"
          value={pct(disclosed + predicted, snap.total)}
          icon={PieChart}
          tone="purple"
        />
      </div>
      {error ? (
        <Problem error={error} retry={refetch} />
      ) : !data ? (
        <Loading />
      ) : (
        <>
          <section className="panel section">
            <div className="row">
              <h2>Salary benchmarks</h2>
              <Go to="/jobs?salary_type=disclosed">
                Explore disclosed salaries
              </Go>
            </div>
            {data.verified.length ? (
              <>
                <p>
                  Verified, disclosed ranges grouped by role, country, currency
                  and period. Each statistic compares lower and upper bounds
                  separately.
                </p>
                {data.verified.map((g) => (
                  <div className="benchmark" key={JSON.stringify(g)}>
                    <h3>
                      {country(g.country_code)} · {label(g.role)} ·{" "}
                      {g.salary_currency} / {g.salary_period}
                    </h3>
                    <p>
                      {fmt(g.postings)} postings · Median {fmt(g.median_min)} –{" "}
                      {fmt(g.median_max)} · Average {fmt(g.avg_min)} –{" "}
                      {fmt(g.avg_max)} · Full range {fmt(g.min_salary)} –{" "}
                      {fmt(g.max_salary)}
                    </p>
                  </div>
                ))}
              </>
            ) : (
              <div className="empty bench">
                <span className="symbol indigo">
                  <FileLock2 />
                </span>
                <h3>
                  {data.groups.length &&
                  data.groups.every(
                    (g) => g.salary_period_assumed || g.salary_currency_assumed,
                  )
                    ? "Salary benchmarks are unavailable because currency and pay period have not yet been verified."
                    : "No verified, valid disclosed salary ranges are available for comparison."}
                </h3>
                <p>
                  Comparisons require a valid employer disclosure with a
                  confirmed currency and pay period.
                </p>
              </div>
            )}
          </section>
          <section className="panel section">
            <h2>Salary coverage</h2>
            <p>
              Of {fmt(snap.total)} postings, {fmt(disclosed + predicted)}{" "}
              include a range. Coverage includes estimates made by the source.
            </p>
            <div className="payline">
              {[disclosed, predicted, unknown].map((n, i) => (
                <div key={i} style={{ width: pct(n, snap.total) }} />
              ))}
            </div>
            {data.groups.map((g) => (
              <div key={JSON.stringify(g)} className="row payout">
                <b>
                  {label(g.salary_type)} · {fmt(g.postings)}
                </b>
                <span>
                  {g.salary_currency || "Unknown currency"} (
                  {g.salary_currency_assumed ? "assumed" : "verified"}) ·{" "}
                  {g.salary_period || "Unknown period"} (
                  {g.salary_period_assumed ? "assumed" : "verified"})
                </span>
              </div>
            ))}
            <div className="row payout">
              <b>Unknown · {fmt(unknown)}</b>
              <span>No salary stated</span>
            </div>
            <Note>
              We excluded {fmt(excluded)} invalid salary{" "}
              {excluded === 1 ? "range" : "ranges"} from benchmarks. Source
              predictions never contribute to benchmarks.
            </Note>
          </section>
        </>
      )}
    </>
  );
}
