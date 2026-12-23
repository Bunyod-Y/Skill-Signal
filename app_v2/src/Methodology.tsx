import { ChevronDown } from "lucide-react";
import {
  flexRender,
  getCoreRowModel,
  useReactTable,
  type ColumnDef,
} from "@tanstack/react-table";
import {
  country,
  date,
  fmt,
  label,
  pct,
  sum,
  useData,
  useMarket,
  windowDates,
  type Coverage,
} from "./data";
import { Attribution, Intro, Loading, Note, Problem } from "./ui";
const columns: ColumnDef<Coverage>[] = [
  {
    header: "Source",
    cell: ({ row }) => <Attribution source={row.original.source} />,
  },
  { header: "Country", cell: ({ row }) => country(row.original.country_code) },
  { header: "Observed", accessorKey: "postings_observed" },
  { header: "Companies", accessorKey: "distinct_companies" },
  { header: "With skills", accessorKey: "postings_with_skills" },
  { header: "New", accessorKey: "postings_new_in_snapshot" },
];
const limits: Record<string, string> = {
  seniority_unknown: "Unknown seniority",
  work_mode_unknown: "Unknown work mode",
  employment_unknown: "Unknown employment type",
  city_missing: "Missing city",
  location_vague: "Vague location",
  skills_empty: "No skill matched",
};
export default function Methodology() {
  const {
    summary: { coverage },
    snap,
  } = useMarket();
  const { data, error, refetch } =
    useData<Record<string, number>>("limitations");
  const table = useReactTable({
    data: coverage,
    columns,
    getCoreRowModel: getCoreRowModel(),
  });
  const details = [
    [
      "How are postings counted?",
      <>
        Each observed posting counts once in the published snapshot. Repeated
        observations do not add jobs. Company counts use distinct normalized
        names. The publication window uses the employer’s posting date. “New”
        means first ingested on the snapshot build date.
      </>,
    ],
    [
      "How are skills identified?",
      <>
        We match dictionary terms in titles and available descriptions using
        word boundaries. Adzuna descriptions can be truncated at about 500
        characters. A missing match does not rule out a requirement.{" "}
        {fmt(sum(coverage, "postings_with_skills"))} of {fmt(snap.total)}{" "}
        postings matched at least one skill. Demand divides distinct matching
        postings by all postings in the sample or comparison group. Pairs count
        postings mentioning both skills.
      </>,
    ],
    [
      "Which salaries qualify?",
      <>
        Disclosed salaries come from the posting. Predicted salaries are source
        estimates. Unknown means no usable information. Only valid disclosures
        with verified currency and pay period contribute to benchmarks, within
        the same country and role.
      </>,
    ],
    [
      "What data is missing?",
      error ? (
        <Problem error={error} retry={refetch} />
      ) : data ? (
        <div>
          {Object.entries(limits).map(([k, v]) => (
            <div className="row payout" key={k}>
              {v}
              <b>
                {fmt(data[k])} · {pct(data[k], snap.total)}
              </b>
            </div>
          ))}
        </div>
      ) : (
        <Loading />
      ),
    ],
    [
      "Who provides the data?",
      <>
        {snap.demo &&
          "Local examples reproduce selected aggregate counts from a historical sample. All listings and associations are synthetic. "}
        Adzuna data comes from <Attribution source="adzuna" /> for personal and
        academic research. Postings belong to their respective sources and
        employers. Original listings may change or expire.
      </>,
    ],
  ] as const;
  return (
    <>
      <Intro title="Coverage & methodology">
        Learn where the data comes from, how we count postings and what the
        numbers can tell you.
      </Intro>
      <Note>
        This limited sample covers {fmt(snap.total)}{" "}
        {snap.demo ? "synthetic examples" : "observed postings"}. It may omit
        roles, locations and job boards. Availability is unconfirmed.
      </Note>
      <div className="panels method">
        <section className="panel">
          <h2>Source coverage</h2>
          <table>
            <thead>
              {table.getHeaderGroups().map((g) => (
                <tr key={g.id}>
                  {g.headers.map((h) => (
                    <th key={h.id}>
                      {flexRender(h.column.columnDef.header, h.getContext())}
                    </th>
                  ))}
                </tr>
              ))}
            </thead>
            <tbody>
              {table.getRowModel().rows.map((r) => (
                <tr key={r.id}>
                  {r.getVisibleCells().map((c) => (
                    <td
                      data-label={String(c.column.columnDef.header)}
                      key={c.id}
                    >
                      {flexRender(c.column.columnDef.cell, c.getContext())}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
          {coverage.map((c) => (
            <details key={c.source + c.country_code}>
              <summary>
                {label(c.source)} · {country(c.country_code)} <ChevronDown />
              </summary>
              <div>
                <p>
                  Published {windowDates([c])}. Last ingested{" "}
                  {date(c.last_ingested_at, true)}. Last observed{" "}
                  {date(c.last_observed_at, true)}.
                </p>
                <p>
                  {c.postings_without_skills} without skills. Salaries include{" "}
                  {c.postings_salary_disclosed} disclosed,{" "}
                  {c.postings_salary_predicted} predicted and{" "}
                  {c.postings_salary_unknown} unknown. Invalid ranges excluded
                  from benchmarks · {c.postings_salary_excluded_from_stats}.
                </p>
              </div>
            </details>
          ))}
        </section>
        <section className="panel">
          <h2>Published snapshot</h2>
          <dl>
            {Object.entries({
              "Snapshot ID": snap.id,
              "Publication window": windowDates(coverage),
              "Last observation": date(
                coverage
                  .map((c) => c.last_observed_at)
                  .filter(Boolean)
                  .sort()
                  .at(-1),
                true,
              ),
              "Snapshot built": date(snap.built, true),
              "Last successful refresh": date(snap.published, true),
            }).map(([k, v]) => (
              <div key={k}>
                <dt>{k}</dt>
                <dd>{v}</dd>
              </div>
            ))}
          </dl>
        </section>
      </div>
      <section className="section panel">
        <h2>How to read the data</h2>
        {details.map(([title, body]) => (
          <details key={title}>
            <summary>
              {title}
              <ChevronDown />
            </summary>
            <div>{body}</div>
          </details>
        ))}
      </section>
    </>
  );
}
