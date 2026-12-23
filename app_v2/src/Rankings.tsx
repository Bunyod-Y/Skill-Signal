import { Link } from "react-router-dom";
import { type Rank, type Analytics, fmt, jobsUrl, pct, tech } from "./data";
import { Logo, SkillLink } from "./ui";
export function Bars({ rows, total }: { rows: Rank[]; total: number }) {
  return (
    <div className="bars">
      {rows.map(({ skill_key: k, postings_with_skill: n }) => (
        <Link
          key={k}
          to={jobsUrl({ skill: k })}
          title={tech(k) + " in " + fmt(n) + " of " + fmt(total) + " postings"}
        >
          <Logo name={k} size={20} />
          <b>{tech(k)}</b>
          <div className="track">
            <div style={{ width: pct(n, total) }} />
          </div>
          <span>{fmt(n)}</span>
          <strong>{pct(n, total)}</strong>
        </Link>
      ))}
      {!rows.length && <p>No matching skills.</p>}
    </div>
  );
}
export function Pairs({ pairs }: { pairs: Analytics["pairs"] }) {
  return (
    <div className="pairs">
      {pairs.map(({ skill_1: a, skill_2: b, postings_together: n }) => (
        <div className="row" key={a + ":" + b}>
          <div className="flex flex-wrap items-center gap-2">
            <SkillLink name={a} /> + <SkillLink name={b} />
          </div>
          <b>{fmt(n)}</b>
        </div>
      ))}
      {!pairs.length && <p>No pairs in this sample.</p>}
    </div>
  );
}
