import { lazy, Suspense } from "react";
import { Link, useNavigate } from "react-router-dom";
import {
  ArrowRight,
  ArrowUpRight,
  BriefcaseBusiness,
  Building2,
  CalendarDays,
  Globe2,
  Laptop,
  MapPin,
} from "lucide-react";
import {
  country,
  fmt,
  jobsUrl,
  pct,
  sum,
  tech,
  useMarket,
  useSelection,
  windowDates,
} from "./data";
import { Choice, Go, Loading, Logo, Stat, SkillNote } from "./ui";
const Charts = lazy(() => import("./Charts"));
export default function Overview() {
  const { summary: s, snap } = useMarket();
  const [role, setRole] = useSelection("role", s.options.role);
  const [region, setRegion] = useSelection("country", s.options.country);
  const navigate = useNavigate();
  const count = s.groups.reduce(
    (n, g) =>
      n +
      ((!role || role === g.role) && (!region || region === g.country)
        ? g.postings
        : 0),
    0,
  );
  return (
    <>
      <section className="hero">
        <img alt="" src="/layers.svg" className="art" />
        <h1>
          Which <span>skills</span> do
          <br /> employers mention?
        </h1>
        <p>
          Explore real job postings and discover the technologies shaping your
          next career move.
        </p>
        <form
          className="finder"
          onSubmit={(e) => {
            e.preventDefault();
            navigate(jobsUrl({ role, country: region }));
          }}
        >
          <Choice
            name="Job role"
            options={s.options.role}
            icon={BriefcaseBusiness}
            value={role}
            onChange={setRole}
            placeholder="All job roles"
          />
          <Choice
            name="Country"
            options={s.options.country}
            icon={MapPin}
            value={region}
            onChange={setRegion}
            format={country}
            placeholder="All countries"
          />
          <button className="primary">
            View {fmt(count)} {count === 1 ? "job" : "jobs"}
            <ArrowRight size={19} />
          </button>
        </form>
      </section>
      <section className="stats" aria-label="Market summary">
        <Stat
          icon={BriefcaseBusiness}
          name="Observed job postings"
          value={fmt(snap.total)}
        />
        <Stat
          icon={Building2}
          name="Distinct companies"
          value={fmt(s.companies)}
          tone="blue"
        />
        <Stat
          icon={Laptop}
          name="Remote roles"
          value={fmt(s.remote)}
          tone="green"
        />
        <Stat
          icon={CalendarDays}
          name="Publication dates"
          value={windowDates(s.coverage)}
          tone="purple"
        />
      </section>
      <section className="top">
        <div className="row">
          <h2>Top skills</h2>
          <Go to="/skills">View all skills</Go>
        </div>
        <div className="cards">
          {s.ranking
            .slice(0, 5)
            .map(({ skill_key: k, postings_with_skill: n }) => (
              <Link key={k} to={jobsUrl({ skill: k })} className="skill-card">
                <div className="flex items-center gap-3">
                  <Logo name={k} />
                  <h3>{tech(k)}</h3>
                  <ArrowUpRight size={16} />
                </div>
                <div className="row">
                  <span>
                    <b>{fmt(n)}</b> {n === 1 ? "posting" : "postings"}
                  </span>
                  <strong>{pct(n, snap.total)}</strong>
                </div>
                <div className="track">
                  <div style={{ width: pct(n, snap.total) }} />
                </div>
              </Link>
            ))}
        </div>
        {!s.ranking.length && <p>No skills matched this sample.</p>}
      </section>
      <div className="section row">
        <h2>Market insights</h2>
        <Go to="/methodology">
          <Globe2 size={16} />
          Data coverage
        </Go>
      </div>
      <p className="context">
        Based on {fmt(snap.total)}{" "}
        {snap.demo ? "synthetic examples" : "observed postings"} in a limited
        sample. {pct(sum(s.coverage, "postings_with_skills"), snap.total)}{" "}
        mention at least one tracked skill. Employers disclosed salaries in{" "}
        {pct(sum(s.coverage, "postings_salary_disclosed"), snap.total)}.
      </p>
      <Suspense fallback={<Loading />}>
        <Charts />
      </Suspense>
      <SkillNote />
    </>
  );
}
