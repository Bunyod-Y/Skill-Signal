import { useState } from "react";
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
  PieChart,
  Pie,
} from "recharts";
import {
  dimensions,
  type Dimension,
  type Analytics,
  useData,
  useMarket,
  label,
  pct,
  country,
} from "./data";
import { Choice, Loading, Problem } from "./ui";
import { Bars, Pairs } from "./Rankings";
const colors = [
  "#5852e8",
  "#2ba891",
  "#60a5fa",
  "#a78bfa",
  "#f59e0b",
  "#f472b6",
];
export default function Charts() {
  const { summary, snap } = useMarket();
  const { data, error, refetch } = useData<Analytics>("analytics");
  const [dim, setDim] = useState<Dimension>("work_mode");
  const groups = new Map<string, number>();
  for (const g of summary.groups) {
    const key = g[dim] || "unknown";
    groups.set(key, (groups.get(key) || 0) + g.postings);
  }
  const slices = Array.from(groups, ([k, value], i) => ({
    name: dim === "country" ? country(k) : label(k),
    value,
    fill: k === "unknown" ? "#cbd5e1" : colors[i % colors.length],
  })).sort((a, b) => b.value - a.value);
  if (error) return <Problem error={error} retry={refetch} />;
  if (!data) return <Loading />;
  const trend = data.trend
    .filter((t) => t.posted_date)
    .map((t) => ({
      ...t,
      day: new Date(t.posted_date!).toLocaleDateString("en-US", {
        month: "short",
        day: "numeric",
        timeZone: "UTC",
      }),
    }));
  return (
    <div className="panels">
      <section className="panel">
        <h3>Job publication trend</h3>
        <p>Observed postings by publication date</p>
        {trend.length ? (
          <div className="chart">
            <ResponsiveContainer
              width="100%"
              height="100%"
              minWidth={1}
              initialDimension={{ width: 300, height: 200 }}
            >
              <AreaChart
                data={trend}
                margin={{ left: -30, right: 18, top: 12 }}
              >
                <defs>
                  <linearGradient id="tint" x1="0" x2="0" y1="0" y2="1">
                    <stop stopColor="#6366f1" stopOpacity=".23" />
                    <stop offset="1" stopColor="#6366f1" stopOpacity="0" />
                  </linearGradient>
                </defs>
                <CartesianGrid vertical={false} strokeDasharray="4 4" />
                <XAxis
                  dataKey="day"
                  axisLine={false}
                  tickLine={false}
                  tickMargin={10}
                />
                <YAxis
                  allowDecimals={false}
                  axisLine={false}
                  tickLine={false}
                />
                <Tooltip />
                <Area
                  type="monotone"
                  dataKey="postings"
                  name="Postings"
                  stroke="#4f46e5"
                  strokeWidth={3}
                  fill="url(#tint)"
                  dot={{ r: 3, fill: "white" }}
                  isAnimationActive={false}
                />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        ) : (
          <p>No publication dates available.</p>
        )}
      </section>
      <section className="panel">
        <div className="row">
          <h3>Distribution</h3>
          <Choice
            name="Distribution"
            options={Object.keys(dimensions)}
            value={dim}
            format={(v) => dimensions[v as Dimension]}
            onChange={(v) => setDim(v as Dimension)}
          />
        </div>
        <div className="pie">
          <PieChart width={184} height={184}>
            <Pie
              data={slices}
              dataKey="value"
              innerRadius={60}
              outerRadius={86}
              paddingAngle={2}
              isAnimationActive={false}
            />
            <Tooltip />
          </PieChart>
          <ul>
            {slices.map((s) => (
              <li key={s.name}>
                <i style={{ background: s.fill }} />
                {s.name}
                <b>{s.value}</b>
                {pct(s.value, snap.total)}
              </li>
            ))}
          </ul>
        </div>
      </section>
      <section className="panel">
        <h3>Most mentioned technologies</h3>
        <p>Posting count and share of the full sample</p>
        <Bars rows={summary.ranking.slice(0, 6)} total={snap.total} />
      </section>
      <section className="panel">
        <h3>Common skill pairs</h3>
        <p>Postings mentioning both technologies</p>
        <Pairs pairs={data.pairs.slice(0, 6)} />
      </section>
    </div>
  );
}
