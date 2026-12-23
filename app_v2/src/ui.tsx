import type { ReactNode } from "react";
import * as Select from "@radix-ui/react-select";
import {
  ArrowRight,
  Check,
  ChevronDown,
  ChevronUp,
  CloudOff,
  Database,
  Info,
  RefreshCw,
  type LucideIcon,
  Code2,
} from "lucide-react";
import { Link } from "react-router-dom";
import {
  siDatabricks,
  siDbt,
  siSnowflake,
  siApachespark,
  siKubernetes,
  siDocker,
  siTerraform,
  siGit,
  siApacheairflow,
  siApachekafka,
  siGooglecloud,
} from "simple-icons";
import azure from "devicon/icons/azure/azure-original.svg";
import python from "devicon/icons/python/python-original.svg";
import aws from "devicon/icons/amazonwebservices/amazonwebservices-original.svg";
import { jobsUrl, tech, label, useMarket } from "./data";

const logos: Record<string, typeof siDbt> = {
  dbt: siDbt,
  databricks: siDatabricks,
  snowflake: siSnowflake,
  spark: siApachespark,
  kubernetes: siKubernetes,
  docker: siDocker,
  terraform: siTerraform,
  git: siGit,
  airflow: siApacheairflow,
  kafka: siApachekafka,
  gcp: siGooglecloud,
};
const assets: Record<string, string> = { azure, python, aws };
export function Logo({ name, size = 32 }: { name: string; size?: number }) {
  const icon = logos[name];
  return (
    <span className="logo" aria-hidden style={{ width: size, height: size }}>
      {name === "sql" ? (
        <Database size={size} color="#3978ed" strokeWidth={2.2} />
      ) : assets[name] ? (
        <img src={assets[name]} alt="" />
      ) : icon ? (
        <svg viewBox="0 0 24 24" fill={"#" + icon.hex}>
          <path d={icon.path} />
        </svg>
      ) : (
        <Code2 size={size} />
      )}
    </span>
  );
}
export function Choice({
  name,
  options,
  value,
  onChange,
  placeholder,
  icon: Icon,
  format = label,
  disabled = false,
}: {
  name: string;
  options: string[];
  value: string;
  onChange: (value: string) => void;
  placeholder?: string;
  icon?: LucideIcon;
  format?: (s: string) => string;
  disabled?: boolean;
}) {
  return (
    <Select.Root
      value={value || "__all"}
      onValueChange={(v) => onChange(v === "__all" ? "" : v)}
      disabled={disabled}
    >
      <Select.Trigger className="choice" aria-label={name}>
        {Icon && <Icon size={19} />}
        <span className="truncate">{value ? format(value) : placeholder}</span>
        <Select.Icon asChild>
          <ChevronDown size={16} />
        </Select.Icon>
      </Select.Trigger>
      <Select.Portal>
        <Select.Content
          position="popper"
          sideOffset={6}
          collisionPadding={10}
          className="dropdown"
        >
          <Select.ScrollUpButton>
            <ChevronUp size={16} />
          </Select.ScrollUpButton>
          <Select.Viewport>
            {[...(placeholder ? [""] : []), ...options.filter(Boolean)].map(
              (v) => (
                <Select.Item key={v} value={v || "__all"} className="option">
                  <Select.ItemText>
                    {v ? format(v) : placeholder}
                  </Select.ItemText>
                  <Select.ItemIndicator>
                    <Check size={16} />
                  </Select.ItemIndicator>
                </Select.Item>
              ),
            )}
          </Select.Viewport>
          <Select.ScrollDownButton>
            <ChevronDown size={16} />
          </Select.ScrollDownButton>
        </Select.Content>
      </Select.Portal>
    </Select.Root>
  );
}
export function Intro({
  title,
  children,
}: {
  title: string;
  children: ReactNode;
}) {
  return (
    <div className="intro">
      <h1>{title}</h1>
      <p>{children}</p>
    </div>
  );
}
export function Stat({
  icon: Icon,
  name,
  value,
  tone = "indigo",
}: {
  icon: LucideIcon;
  name: string;
  value: ReactNode;
  tone?: string;
}) {
  return (
    <div className="stat">
      <span className={"symbol " + tone}>
        <Icon size={22} />
      </span>
      <div>
        <span>{name}</span>
        <strong>{value}</strong>
      </div>
    </div>
  );
}
export function Note({ children }: { children: ReactNode }) {
  return (
    <div className="note">
      <Info size={18} />
      <div>{children}</div>
    </div>
  );
}
export function SkillNote() {
  return (
    <Note>
      Skill matching uses titles and available text. Adzuna descriptions can
      stop after about 500 characters, so an unlisted skill may still be
      required.
    </Note>
  );
}
export function SkillLink({ name }: { name: string }) {
  return (
    <Link to={jobsUrl({ skill: name })} className="tag">
      {tech(name)}
    </Link>
  );
}
export function Go({ to, children }: { to: string; children: ReactNode }) {
  return (
    <Link className="go" to={to}>
      {children}
      <ArrowRight size={16} />
    </Link>
  );
}
export function Loading() {
  return (
    <div role="status" aria-label="Loading data" className="skeleton">
      <div />
      <div />
      <div />
    </div>
  );
}
export function Problem({ error, retry }: { error: Error; retry: () => void }) {
  const expired = error.message === "409";
  return (
    <section className="panel empty" role="alert">
      <CloudOff />
      <h2>{expired ? "Snapshot expired" : "Data unavailable"}</h2>
      <p>
        {expired
          ? "Refresh to load the current published data."
          : error.message === "422"
            ? "Check the filter values and date range."
            : "We couldn’t load the published data. Check your Databricks connection or try again shortly."}
      </p>
      <button
        className="btn"
        onClick={() => (expired ? window.location.reload() : retry())}
      >
        <RefreshCw size={16} />
        {expired ? "Refresh" : "Try again"}
      </button>
    </section>
  );
}
export function Attribution({ source }: { source: string }) {
  return source === "adzuna" ? (
    <a href="https://www.adzuna.com" rel="noreferrer" target="_blank">
      The Adzuna API
    </a>
  ) : source === "demo" ? (
    "Synthetic example"
  ) : (
    label(source)
  );
}
export function Sources() {
  const { summary, snap } = useMarket();
  return (
    <span>
      {snap.demo ? (
        "Demo mode · Synthetic listings for testing"
      ) : (
        <>
          Data from{" "}
          {[...new Set(summary.coverage.map((c) => c.source))].map((s) => (
            <span key={s}>
              <Attribution source={s} />{" "}
            </span>
          ))}{" "}
          · Personal and academic research only
        </>
      )}
    </span>
  );
}
