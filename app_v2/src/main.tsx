import { useEffect, useState, lazy, Suspense } from "react";
import { createRoot } from "react-dom/client";
import {
  BrowserRouter,
  Routes,
  Route,
  NavLink,
  Link,
  useLocation,
  Navigate,
} from "react-router-dom";
import { FlaskConical, Menu, UserRound, X } from "lucide-react";
import * as Dialog from "@radix-ui/react-dialog";
import {
  QueryClient,
  QueryClientProvider,
  useQuery,
} from "@tanstack/react-query";
import { motion, MotionConfig } from "motion/react";
import "@fontsource-variable/inter/index.css";
import "./style.css";
import { Market, request, type Snapshot, type Summary, date } from "./data";
import { Loading, Problem, Sources } from "./ui";
import Overview from "./Overview";
const Jobs = lazy(() => import("./Jobs"));
const Skills = lazy(() => import("./Skills"));
const Salaries = lazy(() => import("./Salaries"));
const Methodology = lazy(() => import("./Methodology"));

const pages = ["Overview", "Jobs", "Skills", "Salaries", "Methodology"];
function Header({ snap }: { snap?: Snapshot }) {
  const [open, setOpen] = useState(false);
  const { pathname, search } = useLocation();
  const [saved, setSaved] = useState<Record<string, string>>({});
  useEffect(() => {
    setSaved((previous) => ({ ...previous, [pathname]: search }));
  }, [pathname, search]);
  const links = pages.map((p, i) => {
    const path = i ? "/" + p.toLowerCase() : "/";
    return (
      <NavLink
        key={p}
        to={path + (saved[path] || "")}
        onClick={() => setOpen(false)}
      >
        {p}
      </NavLink>
    );
  });
  return (
    <header>
      <div className="wrap navrow">
        <Link to="/" className="brand">
          <img src="/brand.svg" alt="" />
          SkillSignal
        </Link>
        <nav aria-label="Main">{links}</nav>
        <div className="flex items-center gap-4">
          {snap?.demo && (
            <span className="demo">
              <FlaskConical size={14} />
              Demo mode
            </span>
          )}
          <span className="avatar" aria-label={snap?.initials || "Profile"}>
            {snap?.initials || <UserRound size={19} />}
          </span>
          <Dialog.Root open={open} onOpenChange={setOpen}>
            <Dialog.Trigger
              className="mobile-menu"
              aria-label="Open navigation"
            >
              <Menu />
            </Dialog.Trigger>
            <Dialog.Portal>
              <Dialog.Overlay className="overlay" />
              <Dialog.Content
                aria-describedby={undefined}
                className="mobile-links"
              >
                <Dialog.Title className="sr-only">Navigation</Dialog.Title>
                <Dialog.Close aria-label="Close navigation">
                  <X />
                </Dialog.Close>
                <nav>{links}</nav>
              </Dialog.Content>
            </Dialog.Portal>
          </Dialog.Root>
        </div>
      </div>
    </header>
  );
}
function App() {
  const { pathname } = useLocation();
  const snap = useQuery({
    queryKey: ["snapshot"],
    queryFn: ({ signal }) => request<Snapshot>("snapshot", signal),
  });
  const summary = useQuery({
    queryKey: [snap.data?.pin, "summary"],
    queryFn: ({ signal }) =>
      request<Summary>("summary", signal, snap.data?.pin),
    enabled: !!snap.data,
  });
  useEffect(() => {
    window.scrollTo(0, 0);
    document.title =
      (pages.find((p) => "/" + p.toLowerCase() === pathname) ?? "Overview") +
      " · SkillSignal";
  }, [pathname]);
  return (
    <>
      <a className="skip" href="#main">
        Skip to content
      </a>
      <Header snap={snap.data} />
      <main id="main" className="wrap">
        {snap.error ? (
          <Problem error={snap.error} retry={snap.refetch} />
        ) : summary.error ? (
          <Problem error={summary.error} retry={summary.refetch} />
        ) : !snap.data || !summary.data ? (
          <Loading />
        ) : (
          <Market.Provider value={{ snap: snap.data, summary: summary.data }}>
            <Suspense fallback={<Loading />}>
              <motion.div
                key={pathname}
                initial={{ opacity: 0.8, y: 4 }}
                animate={{ opacity: 1, y: 0 }}
                transition={{ duration: 0.18 }}
              >
                <Routes>
                  <Route path="/" element={<Overview />} />
                  <Route path="/jobs" element={<Jobs />} />
                  <Route path="/skills" element={<Skills />} />
                  <Route path="/salaries" element={<Salaries />} />
                  <Route path="/methodology" element={<Methodology />} />
                  <Route path="*" element={<Navigate to="/" replace />} />
                </Routes>
              </motion.div>
            </Suspense>
            <footer>
              <Sources />
              <Link to="/methodology">
                Snapshot {snap.data.id} · {date(snap.data.published, true)}
              </Link>
            </footer>
          </Market.Provider>
        )}
      </main>
    </>
  );
}
const client = new QueryClient({
  defaultOptions: {
    queries: { retry: false, staleTime: Infinity, refetchOnWindowFocus: false },
  },
});
createRoot(document.getElementById("root")!).render(
  <QueryClientProvider client={client}>
    <MotionConfig reducedMotion="user">
      <BrowserRouter>
        <App />
      </BrowserRouter>
    </MotionConfig>
  </QueryClientProvider>,
);
